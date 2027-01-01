import io
import json
import os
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
        # Price from the bundled card, never this machine's shared rate catalog.
        state = patch("erg.collect.STATE_DIR", str(Path(temp.name) / "state"))
        state.start()
        self.addCleanup(state.stop)
        env = patch.dict("os.environ")
        env.start()
        self.addCleanup(env.stop)
        os.environ.pop("ERG_PRICE_LEDGER", None)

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

    def test_marks_stale_and_suppresses_pace_for_unavailable_values(self):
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
            ["conflicting_observations", "expired", "incomplete", "stale"],
        )
        stale = next(row for row in report["pools"] if row["status"] == "stale")
        self.assertEqual(stale["observed_at"], NOW - 3600)
        self.assertIsNone(stale["used_percent"])
        self.assertIsNone(stale["pace_percentage_points"])

    def test_fizeau_windows_and_limit_ids_are_visible(self):
        for tool, names in (("claude", ("5h", "7d")), ("gemini", ("spark", "pro"))):
            limits = ("five_hour", "weekly") if tool == "claude" else ("gemini_spark", "gemini_pro")
            self.import_snapshots(
                dict(
                    tool=tool,
                    ts=NOW,
                    windows=[dict(name=name, limit_id=limit) for name, limit in zip(names, limits)],
                )
            )
        self.assertEqual(
            {(row["agent"], row["window"], row["limit_id"]) for row in self.placement()["pools"]},
            {
                ("claude", "5h", "five_hour"),
                ("claude", "7d", "weekly"),
                ("gemini", "spark", "gemini_spark"),
                ("gemini", "pro", "gemini_pro"),
            },
        )

    def test_rejected_verdicts_never_echo_or_store_the_value(self):
        for verdict in ("fixture@example.invalid", "finished", "cancelled", "open"):
            with self.subTest(verdict=verdict), redirect_stderr(io.StringIO()) as error:
                with self.assertRaises(SystemExit):
                    self.record(1, verdict)
                diagnostic = error.getvalue().splitlines()[-1]
                self.assertIn("expected accepted or failed", diagnostic)
                self.assertNotIn(verdict, diagnostic)
        self.assertFalse(self.database.exists())

    def test_database_after_record_selects_the_ledger(self):
        target = self.database.with_name("target.db")
        self.assertEqual(self.record(1, "accepted", "--database", str(target)), {"stored": True})
        self.assertFalse(self.database.exists())
        self.assertEqual(self.placement("--database", str(target))["models"][0]["accepted"], 1)

    def test_recent_token_totals_use_canonical_calls_and_summary_only_sessions(self):
        call = dict(
            t="llm",
            uid="fixture-call",
            tool="codex",
            session="fixture",
            model=MODEL,
            ts=NOW,
            fresh_in=10,
            cache_read=2,
            cache_write=3,
            out=4,
            usage_kind="observed",
        )
        summary = dict(
            t="session",
            uid="fixture-summary",
            tool="fizeau",
            session="fixture-summary",
            model="gemini-3.5-flash",
            ts=NOW,
            usage_status="summary_only",
            summary_in=5,
            summary_out=6,
            summary_cache_read=0,
        )
        with closing(store.connect(self.database)) as db:
            store.ingest(
                db,
                map(
                    json.dumps,
                    (
                        call,
                        dict(call, uid="old", ts=NOW - 86401),
                        dict(call, uid="second", model="gpt-5.2", fresh_in=20),
                        dict(summary, tool="codex", session="fixture", model=MODEL, summary_in=99),
                        summary,
                    ),
                ),
                machine="fixture-host",
            )
            store.ingest(db, [json.dumps(call), json.dumps(summary)], machine="fixture-peer")
        self.assertEqual(
            self.placement("--days", "1")["token_totals"],
            [
                dict(
                    agent="codex",
                    model="gpt-5.2",
                    calls=1,
                    summary_sessions=0,
                    fresh_in=20,
                    cache_read=2,
                    cache_write=3,
                    out=4,
                ),
                dict(
                    agent="codex",
                    model=MODEL,
                    calls=1,
                    summary_sessions=0,
                    fresh_in=10,
                    cache_read=2,
                    cache_write=3,
                    out=4,
                ),
                dict(
                    agent="fizeau",
                    model="gemini-3.5-flash",
                    calls=0,
                    summary_sessions=1,
                    fresh_in=5,
                    cache_read=0,
                    cache_write=None,
                    out=6,
                ),
            ],
        )

    def test_prices_include_published_gemini_and_exclude_unpublished_rows(self):
        prices = self.placement()["published_prices"]
        gemini = next(row for row in prices if row["model"] == "gemini-3.5-flash")
        self.assertEqual(gemini["price_kind"], "published")
        self.assertEqual(gemini["channel"], "openrouter")
        self.assertGreater(gemini["input"], 0)
        with patch(
            "erg.placement.rates.load",
            return_value={"entries": [gemini, dict(gemini, price_kind="estimated")]},
        ):
            self.assertEqual(self.placement()["published_prices"], [gemini])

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
