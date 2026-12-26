"""Token reconciliation against native session counters, on synthetic data in memory."""

import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from erg import collect, history, store, token_reconcile

CALLS = "SELECT tool,session,fresh_in,cache_read,cache_write,out FROM calls"


def make_db(calls=(), counters=()):
    db = sqlite3.connect(":memory:")
    db.execute(
        "CREATE TABLE calls(tool TEXT,session TEXT,fresh_in INT,cache_read INT,cache_write INT,out INT)"
    )
    db.execute(
        "CREATE TABLE history_usage_snapshots(event_id TEXT,machine TEXT,tool TEXT,session TEXT,"
        "ts INT,input_tokens INT,output_tokens INT,cache_read INT,cache_write INT,total_tokens INT)"
    )
    db.executemany("INSERT INTO calls VALUES(?,?,?,?,?,?)", calls)
    for i, (session, ts, total) in enumerate(counters):
        db.execute(
            "INSERT INTO history_usage_snapshots VALUES(?,?,?,?,?,0,0,0,0,?)",
            (str(i), "m", "claude", session, ts, total),
        )
    return db


class TokenReconciliation(unittest.TestCase):
    def test_match_within_two_percent(self):
        db = make_db(
            [("claude", "a", 600, 300, 50, 50), ("claude", "a", 0, 0, 0, 0)],
            [("a", 1, 500), ("a", 2, 1010)],
        )
        r = token_reconcile.token_reconciliation(db, CALLS)
        self.assertEqual(r["sessions_covered"], 1)
        self.assertEqual(r["sessions_uncovered"], 0)
        row = r["sessions"][0]
        self.assertEqual(
            (row["erg_tokens"], row["native_tokens"], row["abs_diff"]), (1000, 1010, 10)
        )
        self.assertAlmostEqual(row["rel_diff"], 10 / 1010)
        self.assertTrue(r["within_tolerance"])

    def test_mismatch_over_two_percent(self):
        db = make_db([("claude", "a", 900, 0, 0, 0)], [("a", 1, 1000)])
        r = token_reconcile.token_reconciliation(db, CALLS)
        self.assertEqual(r["aggregate"]["abs_diff"], 100)
        self.assertAlmostEqual(r["aggregate"]["rel_diff"], 0.1)
        self.assertFalse(r["within_tolerance"])

    def test_missing_counter_is_uncovered_not_matching(self):
        db = make_db(
            [("claude", "a", 100, 0, 0, 0), ("claude", "b", 5000, 0, 0, 0)], [("a", 1, 100)]
        )
        r = token_reconcile.token_reconciliation(db, CALLS)
        self.assertEqual((r["sessions_covered"], r["sessions_uncovered"]), (1, 1))
        self.assertEqual([s["session"] for s in r["sessions"]], ["a"])
        self.assertEqual(r["aggregate"]["erg_tokens"], 100)

    def test_only_uncovered_has_no_verdict(self):
        db = make_db([("claude", "a", 100, 0, 0, 0)])
        r = token_reconcile.token_reconciliation(db, CALLS)
        self.assertEqual(r["sessions_uncovered"], 1)
        self.assertIsNone(r["aggregate"])
        self.assertIsNone(r["within_tolerance"])

    def test_empty_input(self):
        r = token_reconcile.token_reconciliation(make_db(), CALLS)
        self.assertEqual((r["sessions_covered"], r["sessions_uncovered"]), (0, 0))
        self.assertEqual(r["sessions"], [])
        self.assertIsNone(r["within_tolerance"])

    def test_no_snapshot_table(self):
        db = sqlite3.connect(":memory:")
        db.execute("CREATE TABLE calls(tool,session,fresh_in,cache_read,cache_write,out)")
        db.execute("INSERT INTO calls VALUES('claude','a',1,0,0,0)")
        r = token_reconcile.token_reconciliation(db, CALLS)
        self.assertEqual(r["sessions_uncovered"], 1)

    def test_zero_counter_has_no_relative_difference(self):
        db = make_db([("claude", "a", 5, 0, 0, 0)], [("a", 1, 0)])
        r = token_reconcile.token_reconciliation(db, CALLS)
        self.assertIsNone(r["sessions"][0]["rel_diff"])
        self.assertIsNone(r["within_tolerance"])

    def test_counter_only_session_is_counted_separately(self):
        r = token_reconcile.token_reconciliation(make_db([], [("z", 1, 9)]), CALLS)
        self.assertEqual(r["counter_only_sessions"], 1)
        self.assertEqual(r["sessions_covered"], 0)

    def test_exposed_by_history_reconciliation(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        for key, value in (
            ("HOME", str(root)),
            ("STATE_DIR", str(root / "state")),
            ("machine_name", lambda: "host"),
        ):
            p = patch.object(collect, key, value)
            p.start()
            self.addCleanup(p.stop)
        db = store.connect(str(root / "erg.db"))
        self.addCleanup(db.close)
        out = history.reconciliation(db)
        self.assertIn("token_reconciliation", out)
        self.assertEqual(out["token_reconciliation"]["sessions_covered"], 0)


if __name__ == "__main__":
    unittest.main()
