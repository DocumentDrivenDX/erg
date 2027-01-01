"""Host metrics read from the iStat history archive (PRD FR-8, FR-9) using a synthetic database."""

import io
import os
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from unittest.mock import patch

from erg import collect

SCHEMA = """
CREATE TABLE cpu(time INT, interval INT, user REAL, system REAL);
CREATE TABLE memory(time INT, interval INT, pressure REAL, wired REAL, app REAL, compressed REAL, total REAL);
CREATE TABLE load(time INT, interval INT, one REAL, five REAL, fifteen REAL);
CREATE TABLE diskactivity(time INT, interval INT, key INT, read REAL, write REAL, readpeak REAL, writepeak REAL);
CREATE TABLE network(time INT, interval INT, key INT, upload REAL, download REAL, uploadpeak REAL, downloadpeak REAL);
CREATE TABLE gpu(time INT, interval INT, key INT, processor REAL, memory REAL);
CREATE TABLE swap(time INT, interval INT, swap REAL);
CREATE TABLE sensors(time INT, interval INT, key INT, value REAL, peak REAL);
CREATE TABLE battery(time INT, interval INT, key INT, percentage REAL, source INT);
"""
OLD, NEW = 1000, 2000


def build_db(home):
    d = Path(home, "Library", "Application Support", "iStat Menus 7", "history")
    d.mkdir(parents=True)
    db = sqlite3.connect(d / "history.db")
    db.executescript(SCHEMA)
    for t in (OLD, NEW):
        db.execute("INSERT INTO cpu VALUES (?,60,10,5)", (t,))
        db.execute("INSERT INTO memory VALUES (?,60,25,4000,3000,1000,16000)", (t,))
        db.execute("INSERT INTO load VALUES (?,60,1.5,1,1)", (t,))
        db.executemany(
            "INSERT INTO diskactivity VALUES (?,60,?,?,?,?,?)",
            [(t, 1, 100, 50, 300, 90), (t, 2, 20, 10, 400, 80)],
        )
        db.executemany("INSERT INTO gpu VALUES (?,60,?,?,?)", [(t, 1, 35, 512), (t, 2, 60, 256)])
        db.executemany(
            "INSERT INTO sensors VALUES (?,60,?,?,?)",
            [(t, 1, 55.5, 70.0), (t, 2, 80.0, 90.0), (t, 3, 1800, 2200)],
        )
    db.commit()
    db.close()


class IstatHostMetrics(unittest.TestCase):
    def run_istat(self, home, since):
        rows, tmps = [], []
        real = tempfile.mkdtemp

        def spy(*a, **k):
            tmps.append(real(*a, **k))
            return tmps[-1]

        err = io.StringIO()
        with patch.object(collect, "HOME", home), patch.object(
            collect, "emit", rows.append
        ), patch.object(tempfile, "mkdtemp", spy), redirect_stderr(err):
            collect.collect_istat(since)
        return rows, tmps, err.getvalue()

    def test_gpu_memory_disk_and_thermal_metrics(self):
        with tempfile.TemporaryDirectory() as home:
            build_db(home)
            rows, _, err = self.run_istat(home, NEW)
        self.assertEqual(err, "")
        by = {r["m"]: r for r in rows}
        self.assertTrue(all(r["t"] == "metric" and r["src"] == "istat" for r in rows))
        self.assertTrue(all(r["ts"] == NEW and r["iv"] == 60 for r in rows))
        # GPU takes the busiest key per sample
        self.assertEqual(by["gpu"]["v"], 60.0)
        self.assertEqual(by["gpu_mem"]["v"], 512.0)
        # memory
        self.assertEqual(by["mem_pressure"]["v"], 25.0)
        self.assertEqual(by["mem_mb"]["v"], 8000.0)
        self.assertEqual(by["mem_pct"]["v"], 50.0)
        self.assertEqual(by["mem_compressed_mb"]["v"], 1000.0)
        # disk sums values across keys and keeps the highest peak
        self.assertEqual((by["disk_r"]["v"], by["disk_r"]["pk"]), (120.0, 400.0))
        self.assertEqual((by["disk_w"]["v"], by["disk_w"]["pk"]), (60.0, 90.0))
        # sensors: 20-125 is temperature, above 300 is fan speed
        self.assertEqual((by["temp_max"]["v"], by["temp_max"]["pk"]), (80.0, 90.0))
        self.assertEqual(by["fan_rpm"]["v"], 1800.0)
        self.assertEqual(
            (by["cpu"]["v"], by["cpu_user"]["v"], by["cpu_sys"]["v"]), (15.0, 10.0, 5.0)
        )
        self.assertEqual(by["load1"]["v"], 1.5)

    def test_memory_percent_omitted_without_total(self):
        with tempfile.TemporaryDirectory() as home:
            build_db(home)
            db = sqlite3.connect(
                Path(
                    home, "Library", "Application Support", "iStat Menus 7", "history", "history.db"
                )
            )
            db.execute("UPDATE memory SET total=0")
            db.commit()
            db.close()
            rows, _, _ = self.run_istat(home, NEW)
        names = {r["m"] for r in rows}
        self.assertIn("mem_mb", names)
        self.assertNotIn("mem_pct", names)

    def test_since_cutoff_filters_older_rows(self):
        with tempfile.TemporaryDirectory() as home:
            build_db(home)
            both, _, _ = self.run_istat(home, 0)
            recent, _, _ = self.run_istat(home, OLD + 1)
            none, _, _ = self.run_istat(home, NEW + 1)
        self.assertEqual({r["ts"] for r in both}, {OLD, NEW})
        self.assertEqual({r["ts"] for r in recent}, {NEW})
        self.assertEqual(len(both), 2 * len(recent))
        self.assertEqual(none, [])

    def test_temp_copy_is_removed_and_source_untouched(self):
        with tempfile.TemporaryDirectory() as home:
            build_db(home)
            src = Path(home, "Library", "Application Support", "iStat Menus 7", "history")
            before = (src / "history.db").read_bytes()
            rows, tmps, _ = self.run_istat(home, 0)
            self.assertTrue(rows)
            self.assertEqual(len(tmps), 1)
            self.assertFalse(os.path.exists(tmps[0]))
            self.assertEqual((src / "history.db").read_bytes(), before)

    def test_temp_copy_is_removed_when_database_is_unreadable(self):
        with tempfile.TemporaryDirectory() as home:
            build_db(home)
            db = Path(
                home, "Library", "Application Support", "iStat Menus 7", "history", "history.db"
            )
            db.write_bytes(b"not a database" * 100)
            rows, tmps, err = self.run_istat(home, 0)
        self.assertEqual(rows, [])
        self.assertIn("istat adapter", err)
        self.assertFalse(os.path.exists(tmps[0]))

    def test_missing_history_db_yields_no_rows_and_no_error(self):
        with tempfile.TemporaryDirectory() as home:
            rows, tmps, err = self.run_istat(home, 0)
        self.assertEqual((rows, tmps, err), ([], [], ""))


if __name__ == "__main__":
    unittest.main()
