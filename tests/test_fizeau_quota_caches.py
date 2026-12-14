"""Wiring tests: fizeau quota caches must degrade safely through collection.

Every cache file below is invented synthetic data; the sentinels mark values
that must never reach an emitted row or a stored column.
"""

import contextlib
import io
import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from typing import Optional
from unittest.mock import patch

from erg import accounting, cli, collect, fizeau_caches, store

EMAIL = "owner@private.invalid"
ORG = "Acme-PRIVATE-SENTINEL"
TOKEN = "tok-PRIVATE-SENTINEL"
DOLLARS = "$9.99-USD-PRIVATE-SENTINEL"

CAPTURED = "2026-10-16T12:00:00Z"
STALE = "2020-01-02T03:04:05Z"
# Hostile values a crafted cache can carry; neither may reach the store.
SURROGATE = "\ud800"
HUGE_INT = 2**63


def snapshot(captured: Optional[str] = CAPTURED, windows=None, **extra):
    """Synthetic fizeau snapshot in the v0.17.5 on-disk shape."""
    cache = {
        "windows": (
            [
                {
                    "name": "5h",
                    "limit_id": "five_hour",
                    "window_minutes": 300,
                    "used_percent": 40.0,
                }
            ]
            if windows is None
            else windows
        ),
        "source": "pty",
        "account": {
            "email": EMAIL,
            "plan_type": "max",
            "org_name": ORG,
            "access_token": TOKEN,
            "cost_usd": DOLLARS,
        },
    }
    if captured is not None:
        cache["captured_at"] = captured
    cache.update(extra)
    return cache


class FizeauQuotaCaches(unittest.TestCase):
    def setUp(self):
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        self.root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        self.state = self.root / "state"
        stack.enter_context(patch.dict(os.environ, {"ERG_STATE_DIR": str(self.state)}, clear=True))
        stack.enter_context(patch.object(collect, "HOME", str(self.root)))
        stack.enter_context(patch.object(collect, "STATE_DIR", str(self.state)))
        stack.enter_context(patch.object(collect, "PERF_STATE", str(self.state / "perf.state")))
        stack.enter_context(patch.object(collect, "PERF_FILE", str(self.state / "perf.jsonl")))
        self.caches = self.root / ".local" / "state" / "fizeau"

    def write_cache(self, tool, value=None, raw=None):
        path = self.caches / (tool + "-quota.json")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value) if raw is None else raw)
        return path

    def run_collect(self):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            skipped = fizeau_caches.collect_fizeau_quota()
        rows = [json.loads(line) for line in output.getvalue().splitlines()]
        return rows, skipped

    @staticmethod
    def quota(rows):
        return [row for row in rows if row["t"] == "quota"]

    @staticmethod
    def source_row(rows):
        return next(row for row in rows if row["t"] == "source")

    def test_all_four_caches_project_with_honest_capture_times(self):
        self.write_cache(
            "claude",
            snapshot(
                windows=[
                    {
                        "name": "5h",
                        "limit_id": "five_hour",
                        "window_minutes": 300,
                        "used_percent": 40.0,
                    },
                    {"name": "7d", "limit_id": "weekly", "window_minutes": 10080},
                ]
            ),
        )
        self.write_cache("codex", snapshot())
        self.write_cache("gemini", snapshot())
        self.write_cache("grok", snapshot())
        rows, skipped = self.run_collect()
        quota = self.quota(rows)
        self.assertEqual(
            [(row["tool"], row["window"]) for row in quota],
            [("claude", "5h"), ("claude", "7d"), ("codex", "5h"), ("gemini", "5h"), ("grok", "5h")],
        )
        stamp = collect.parse_ts(CAPTURED)
        for row in quota:
            self.assertEqual(row["ts"], stamp)
            self.assertEqual(row["provenance"], "fizeau_quota_cache")
            self.assertEqual(row["event"], "snapshot")
            self.assertEqual(row["session"], "")
            self.assertEqual(row["account_key"], "")
            self.assertEqual(row["subscription_key"], "")
        # A window without used_percent stays null, never a fabricated zero.
        self.assertIsNone(quota[1]["used_percent"])
        self.assertEqual(quota[0]["used_percent"], 40.0)
        status = self.source_row(rows)
        self.assertEqual(
            (status["tool"], status["files"], status["errors"], status["status"]),
            ("fizeau_quota", 4, 0, "available"),
        )
        self.assertEqual(skipped, 0)
        stored = json.dumps(rows)
        for secret in (EMAIL, ORG, TOKEN, DOLLARS):
            self.assertNotIn(secret, stored)

    def test_missing_caches_stay_unknown(self):
        # Absent directory: nothing breaks, nothing is invented.
        rows, skipped = self.run_collect()
        self.assertEqual(self.quota(rows), [])
        status = self.source_row(rows)
        self.assertEqual(
            (status["files"], status["errors"], status["status"]), (0, 0, "no_history")
        )
        self.assertEqual(skipped, 0)
        # Partial presence: absent tools simply emit no rows.
        self.write_cache("claude", snapshot())
        self.write_cache("grok", snapshot())
        rows, _ = self.run_collect()
        self.assertEqual({row["tool"] for row in self.quota(rows)}, {"claude", "grok"})

    def test_unreadable_caches_degrade_without_breaking_collection(self):
        self.write_cache("claude", snapshot())
        self.write_cache("codex", raw="{not json")
        self.write_cache("gemini", raw="[1,2,3]")
        rows, skipped = self.run_collect()
        self.assertEqual([row["tool"] for row in self.quota(rows)], ["claude"])
        status = self.source_row(rows)
        self.assertEqual((status["files"], status["errors"], status["status"]), (1, 2, "partial"))
        self.assertEqual(skipped, 0)

    def test_oversized_symlink_and_directories_are_skipped(self):
        oversized = self.caches / "claude-quota.json"
        oversized.parent.mkdir(parents=True)
        oversized.write_text("x" * (fizeau_caches.QUOTA_LIMIT + 1))
        (self.caches / "grok-quota.json").mkdir(parents=True)
        outside = self.root / "outside.json"
        outside.write_text(json.dumps(snapshot()))
        (self.caches / "codex-quota.json").symlink_to(outside)
        self.write_cache("gemini", snapshot())
        rows, skipped = self.run_collect()
        self.assertEqual([row["tool"] for row in self.quota(rows)], ["gemini"])
        status = self.source_row(rows)
        self.assertEqual(
            (status["files"], status["errors"], status["skipped"], status["status"]),
            (1, 0, 3, "partial"),
        )
        self.assertEqual(skipped, 3)

    def test_stale_and_undated_caches_never_break_collection(self):
        self.write_cache("claude", snapshot(captured=STALE))
        self.write_cache("codex", snapshot(captured="not-a-time"))
        self.write_cache("gemini", snapshot(captured=None))
        self.write_cache("grok", snapshot())
        rows, _ = self.run_collect()
        by_tool = {}
        for row in self.quota(rows):
            by_tool.setdefault(row["tool"], []).append(row)
        self.assertEqual(set(by_tool), {"claude", "grok"})
        # A stale cache keeps its honest old observation time instead of being
        # re-dated "now"; undated snapshots degrade rather than guess.
        self.assertEqual(by_tool["claude"][0]["ts"], collect.parse_ts(STALE))
        self.assertLess(by_tool["claude"][0]["ts"], int(time.time()) - 86400)
        self.assertEqual(by_tool["grok"][0]["ts"], collect.parse_ts(CAPTURED))
        status = self.source_row(rows)
        self.assertEqual((status["files"], status["errors"], status["status"]), (2, 2, "partial"))

    def test_state_dir_environment_override_wins(self):
        self.write_cache("grok", snapshot())
        custom = self.root / "custom-fizeau"
        custom.mkdir()
        (custom / "claude-quota.json").write_text(json.dumps(snapshot()))
        with patch.dict(os.environ, {"FIZEAU_STATE_DIR": str(custom)}):
            rows, _ = self.run_collect()
        self.assertEqual([row["tool"] for row in self.quota(rows)], ["claude"])

    def test_ingest_keeps_unknowns_private_and_idempotent(self):
        self.write_cache(
            "claude",
            snapshot(
                windows=[
                    {
                        "name": "5h",
                        "limit_id": "five_hour",
                        "window_minutes": 300,
                        "used_percent": 40.0,
                    },
                    {"name": "7d", "limit_id": "weekly"},
                ]
            ),
        )
        self.write_cache("codex", snapshot(windows=[{"name": "primary"}]))
        rows, _ = self.run_collect()
        db = store.connect(str(self.root / "ledger.db"))
        self.addCleanup(db.close)
        lines = list(map(json.dumps, rows))
        store.ingest(db, lines, machine="host")
        first = len(accounting.rows(db, "quota_events"))
        # Re-collecting an unchanged cache upserts; history never duplicates.
        store.ingest(db, lines, machine="host")
        stored = list(accounting.rows(db, "quota_events"))
        self.assertEqual(len(stored), first)
        weekly = next(row for row in stored if row["window"] == "7d")
        self.assertIsNone(weekly["used_percent"])
        self.assertIsNone(weekly["window_minutes"])
        codex = next(row for row in stored if row["tool"] == "codex")
        self.assertIsNone(codex["used_percent"])
        for row in stored:
            self.assertEqual(row["provenance"], "fizeau_quota_cache")
            self.assertEqual(row["account_key"], "")
        blob = json.dumps(stored, default=str)
        for secret in (EMAIL, ORG, TOKEN, DOLLARS):
            self.assertNotIn(secret, blob)

    def test_sync_one_local_collection_includes_quota_caches(self):
        self.write_cache("claude", snapshot())
        self.write_cache("grok", snapshot())
        db = store.connect(str(self.root / "ledger.db"))
        self.addCleanup(db.close)
        with contextlib.redirect_stdout(io.StringIO()):
            cli.sync_one(db, None, offline=True)
        stored = list(accounting.rows(db, "quota_events"))
        self.assertEqual({row["tool"] for row in stored}, {"claude", "grok"})
        self.assertTrue(all(row["provenance"] == "fizeau_quota_cache" for row in stored))
        # Missing caches degrade the same way through the wired path.
        db.execute("DELETE FROM quota_events")
        for path in self.caches.glob("*-quota.json"):
            path.unlink()
        with contextlib.redirect_stdout(io.StringIO()):
            cli.sync_one(db, None, offline=True)
        self.assertEqual(list(accounting.rows(db, "quota_events")), [])

    def test_surrogate_text_rejects_window_and_degrades_source(self):
        # An unpaired surrogate crashes the store's UTF-8 bind downstream, so
        # the window is rejected before emission while its neighbours survive.
        self.write_cache(
            "claude",
            snapshot(
                windows=[
                    {"name": "5h" + SURROGATE, "limit_id": "five_hour"},
                    {"name": "7d", "limit_id": "weekly", "window_minutes": 10080},
                ]
            ),
        )
        self.write_cache("codex", snapshot())
        rows, skipped = self.run_collect()
        quota = self.quota(rows)
        self.assertEqual(
            [(r["tool"], r["window"]) for r in quota],
            [("claude", "7d"), ("codex", "5h")],
        )
        status = self.source_row(rows)
        self.assertEqual((status["files"], status["errors"], status["skipped"]), (2, 1, 0))
        self.assertEqual(status["status"], "partial")
        db = store.connect(str(self.root / "ledger.db"))
        self.addCleanup(db.close)
        store.ingest(db, list(map(json.dumps, rows)), machine="host")
        stored = accounting.rows(db, "quota_events")
        self.assertEqual(
            [(r["tool"], r["window"]) for r in stored],
            [("claude", "7d"), ("codex", "5h")],
        )

    def test_surrogate_plan_degrades_every_window_of_its_cache(self):
        # The plan label rides on every row, so one hostile label degrades the
        # whole cache while another tool's cache still collects.
        cache = snapshot(windows=[{"name": "5h"}, {"name": "7d"}])
        cache["account"]["plan_type"] = "max" + SURROGATE
        self.write_cache("claude", cache)
        self.write_cache("grok", snapshot())
        rows, _ = self.run_collect()
        self.assertEqual([r["tool"] for r in self.quota(rows)], ["grok"])
        status = self.source_row(rows)
        self.assertEqual((status["files"], status["errors"]), (2, 2))
        self.assertEqual(status["status"], "partial")

    def test_oversized_integers_reject_windows_and_degrade_source(self):
        # Integers past SQLite's signed 64-bit domain overflow the INTEGER
        # bind; each such window is rejected instead of crashing collection,
        # while an out-of-range resets_at_unix clamps to null.
        self.write_cache(
            "claude",
            snapshot(
                windows=[
                    {"name": "5h", "resets_at_unix": HUGE_INT},
                    {"name": "7d", "used_percent": 2**64},
                    {"name": "daily", "window_minutes": 2**70},
                    {"name": "weekly", "limit_id": "weekly", "used_percent": 10.0},
                ]
            ),
        )
        self.write_cache("gemini", snapshot())
        rows, _ = self.run_collect()
        quota = self.quota(rows)
        self.assertEqual(
            [(r["tool"], r["window"]) for r in quota],
            [("claude", "5h"), ("claude", "weekly"), ("gemini", "5h")],
        )
        self.assertIsNone(quota[0]["resets_at"])
        status = self.source_row(rows)
        self.assertEqual((status["files"], status["errors"]), (2, 2))
        self.assertEqual(status["status"], "partial")

    def test_sync_one_survives_hostile_caches(self):
        # The crash surfaced downstream in cli.sync_one/store.ingest; hostile
        # caches now degrade without breaking the sync or losing clean rows.
        self.write_cache(
            "claude",
            snapshot(
                windows=[
                    {"name": "5h" + SURROGATE, "used_percent": 1.0},
                    {"name": "7d", "used_percent": 2.0},
                ]
            ),
        )
        self.write_cache("codex", snapshot(windows=[{"name": "5h", "used_percent": HUGE_INT}]))
        db = store.connect(str(self.root / "ledger.db"))
        self.addCleanup(db.close)
        with contextlib.redirect_stdout(io.StringIO()):
            cli.sync_one(db, None, offline=True)
        stored = accounting.rows(db, "quota_events")
        self.assertEqual([(r["tool"], r["window"]) for r in stored], [("claude", "7d")])


if __name__ == "__main__":
    unittest.main()
