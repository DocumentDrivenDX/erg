import io
import json
import sqlite3
import tempfile
import unittest
from contextlib import closing, redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from erg import cli, quota_import, store

NOW = 1790812800
MODEL = "gpt-5.4"


class Placement(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.database = Path(temp.name) / "ledger.db"

    def placement(self, *args):
        with patch("erg.placement.time.time", return_value=NOW), redirect_stdout(
            io.StringIO()
        ) as out:
            cli.main(["placement", "--database", str(self.database), *args])
        return json.loads(out.getvalue())

    def record(self, job, outcome, *args, finished=NOW, model=MODEL):
        return self.placement(
            "record",
            "--job-id",
            f"00000000-0000-4000-8000-{job:012d}",
            "--model",
            model,
            "--outcome",
            outcome,
            "--finished-at",
            str(finished),
            *args,
        )

    def import_snapshots(self, *snapshots):
        with closing(store.connect(self.database)) as db:
            quota_import.ingest(db, io.BytesIO("\n".join(map(json.dumps, snapshots)).encode()))

    def snapshot(self, *, ts=NOW - 60, used=60, reset=NOW + 1740, **labels):
        return dict(
            dict({"machine": "fixture-host", "tool": "codex"}, **labels),
            ts=ts,
            windows=[
                dict(name="session", used_percent=used, window_minutes=60, resets_at_unix=reset)
            ],
        )

    def test_missing_ledger_is_read_only_and_unknown(self):
        report = self.placement()
        self.assertEqual(report["quota_status"], "no_current_pace")
        self.assertEqual(report["outcome_status"], "no_recent_dispatcher_outcomes")
        self.assertFalse(self.database.exists())

    def test_reports_accepted_failed_and_only_measured_durations(self):
        self.assertEqual(self.record(1, "accepted", "--duration-seconds", "20"), {"stored": True})
        self.assertEqual(self.record(1, "accepted", "--duration-seconds", "20"), {"stored": False})
        self.record(2, "failed")
        self.record(3, "accepted", finished=NOW - 2 * 86400)
        self.record(4, "failed", finished=NOW + 1)
        self.record(5, "failed", model="claude-sonnet-4-6")
        self.assertEqual(
            self.placement("--days", "1")["models"],
            [
                dict(
                    model="claude-sonnet-4-6",
                    accepted=0,
                    failed=1,
                    success_rate=0,
                    timed_jobs=0,
                    mean_duration_seconds=None,
                ),
                dict(
                    model=MODEL,
                    accepted=1,
                    failed=1,
                    success_rate=0.5,
                    timed_jobs=1,
                    mean_duration_seconds=20,
                ),
            ],
        )

    def test_rejects_sensitive_model_values_and_conflicting_replays(self):
        self.record(1, "accepted")
        with redirect_stderr(io.StringIO()) as error:
            with self.assertRaises(SystemExit):
                self.record(1, "failed")
            with self.assertRaises(SystemExit):
                self.record(2, "accepted", model="invented@example.invalid")
        self.assertNotIn("invented@", error.getvalue())
        self.assertIn("conflicting outcome", error.getvalue())
        self.assertEqual(self.placement()["models"][0]["accepted"], 1)
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM placement_outcomes").fetchone(), (1,))

    def test_quota_uses_latest_reading_and_only_maps_explicit_shared_sources(self):
        self.import_snapshots(
            self.snapshot(used=5, ts=NOW - 120),
            self.snapshot(),
            self.snapshot(machine="fixture-peer", ts=NOW - 30, used=75, reset=NOW + 1770),
            self.snapshot(ts=NOW + 1, used=100),
        )
        pools = self.placement()["pools"]
        self.assertEqual(len(pools), 2)
        self.assertEqual(sorted(row["pace_percentage_points"] for row in pools), [10, 25])
        config = self.database.with_name("pools.json")
        config.write_text(json.dumps({row["source_ids"][0]: "fixture-pool" for row in pools}))
        merged = self.placement("--pool-map", str(config))["pools"]
        self.assertEqual(len(merged), 1)
        self.assertEqual(merged[0]["pool"], "fixture-pool")
        self.assertEqual(merged[0]["used_percent"], 75)

    def test_ignores_stale_and_suppresses_pace_for_missing_expired_and_conflicting_values(self):
        self.import_snapshots(
            self.snapshot(machine="stale", ts=NOW - 3600),
            self.snapshot(machine="missing", used=None),
            self.snapshot(machine="expired", reset=NOW - 1),
            self.snapshot(machine="conflict-one", used=20),
            self.snapshot(machine="conflict-two", used=30),
        )
        pools = self.placement()["pools"]
        observed = [row for row in pools if row["status"] == "observed"]
        config = self.database.with_name("pools.json")
        config.write_text(json.dumps({row["source_ids"][0]: "fixture-pool" for row in observed}))
        report = self.placement("--pool-map", str(config))
        self.assertEqual(report["quota_status"], "no_current_pace")
        self.assertEqual(
            sorted(row["status"] for row in report["pools"]),
            ["conflicting_observations", "expired", "incomplete"],
        )

    def test_reads_legacy_quota_columns_without_migrating(self):
        with closing(sqlite3.connect(self.database)) as db, db:
            db.execute(
                """CREATE TABLE quota_events(ts, machine, tool, provider, provenance, account_key,
                   subscription_key, installation, session, limit_id, window, used_percent,
                   window_minutes, resets_at, event)"""
            )
            db.execute(
                "INSERT INTO quota_events VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    NOW,
                    "fixture-host",
                    "codex",
                    "codex",
                    "fixture",
                    "",
                    "",
                    "",
                    "",
                    "",
                    "weekly",
                    0,
                    60,
                    NOW + 3600,
                    "snapshot",
                ),
            )
        data = self.placement()
        self.assertEqual(data["pools"][0]["pace_percentage_points"], 0)
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(len(db.execute("PRAGMA table_info(quota_events)").fetchall()), 15)
