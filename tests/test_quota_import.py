"""Saved quota readings reach the normal local ledger through the CLI."""

import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from erg import accounting, cli, quota_import, store


class QuotaImport(unittest.TestCase):
    def test_cli_imports_context_and_orca_windows_and_replays(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "quota.jsonl"
            path.write_text(
                "\n".join(
                    json.dumps(s)
                    for s in (
                        dict(
                            ts=1790812800,
                            machine="fixture-host",
                            tool="codex",
                            project="fixture-project",
                            model="fixture-model",
                            windows=[dict(name="weekly", used_percent=0)],
                        ),
                        dict(
                            ts=1790812860,
                            result={
                                "rateLimits": {
                                    "codex": {
                                        "weekly": {"resetsAt": 1790816400000},
                                        "omittedField": "fixture-ignored",
                                    }
                                }
                            },
                        ),
                    )
                ),
                encoding="utf-8",
            )
            database = str(Path(temp) / "ledger.db")
            args = ["accounts", "import-quota", "--file", str(path)]
            connect = store.connect
            with patch.object(store, "connect", side_effect=lambda: connect(database)):
                for _ in range(2):
                    with redirect_stdout(io.StringIO()) as output:
                        cli.main(args)
                    self.assertEqual(json.loads(output.getvalue()), {"imported": 2})
            db = connect(database)
            self.addCleanup(db.close)
            self.assertEqual(
                db.execute(
                    """SELECT machine,tool,project,model,window,used_percent,resets_at,provenance
                    FROM quota_events ORDER BY ts"""
                ).fetchall(),
                [
                    (
                        "fixture-host",
                        "codex",
                        "fixture-project",
                        "fixture-model",
                        "weekly",
                        0,
                        None,
                        "fizeau_quota_cache",
                    ),
                    (
                        "unknown",
                        "codex",
                        None,
                        None,
                        "weekly",
                        None,
                        1790816400,
                        "orca_account_list",
                    ),
                ],
            )
            payloads = db.execute("SELECT payload FROM observations ORDER BY seq").fetchall()
            self.assertEqual(len(payloads), 2)
            self.assertEqual(json.loads(payloads[0][0])["model"], "fixture-model")
            self.assertNotIn("fixture-ignored", payloads[1][0])

    def test_import_does_not_shorten_the_next_collection(self):
        with tempfile.TemporaryDirectory() as temp:
            db = store.connect(str(Path(temp) / "ledger.db"))
            self.addCleanup(db.close)
            snapshot = b'{"ts":1790812800,"machine":"%s","rateLimits":{"codex":{"weekly":{}}}}\n'
            quota_import.ingest(db, io.BytesIO(snapshot % b"never-synced"))
            self.assertIsNone(store.last_sync(db, "never-synced"))
            with db:
                db.execute("INSERT INTO machines(machine,last_sync) VALUES('synced',5)")
            quota_import.ingest(db, io.BytesIO(snapshot % b"synced"))
            self.assertEqual(store.last_sync(db, "synced"), 5)

    def test_one_reset_grant_counts_once_across_labels(self):
        with tempfile.TemporaryDirectory() as temp:
            db = store.connect(str(Path(temp) / "ledger.db"))
            self.addCleanup(db.close)
            limits = {"codex": {"rateLimitResetCredits": {"availableCount": 1}}}
            lines = [
                dict(ts=1790812800, machine="one", project="fixture-a", rateLimits=limits),
                dict(ts=1790812860, machine="two", project="fixture-b", rateLimits=limits),
            ]
            quota_import.ingest(db, io.BytesIO("\n".join(map(json.dumps, lines)).encode()))
            grants = [
                row
                for row in accounting.rows(db, "quota_events")
                if row["event"] == "reset_credit_granted"
            ]
            self.assertEqual([row["project"] for row in grants], [None])

    def test_corrected_reading_replaces_one_still_awaiting_projection(self):
        with tempfile.TemporaryDirectory() as temp:
            db = store.connect(str(Path(temp) / "ledger.db"))
            self.addCleanup(db.close)
            snapshot = b'{"ts":1790812800,"rateLimits":{"codex":{"weekly":{"usedPercent":%d}}}}\n'
            for used in (1, 2):
                quota_import.ingest(db, io.BytesIO(snapshot % used))
            self.assertEqual(db.execute("SELECT used_percent FROM quota_events").fetchall(), [(2,)])

    def test_invalid_line_rolls_back_earlier_rows(self):
        with tempfile.TemporaryDirectory() as temp:
            db = store.connect(str(Path(temp) / "ledger.db"))
            self.addCleanup(db.close)
            snapshot = b'{"ts":1790812800,"rateLimits":{"codex":{"weekly":{}}}}\n'
            with self.assertRaisesRegex(ValueError, "line 2"):
                quota_import.ingest(db, io.BytesIO(snapshot + b'{"ts":false}\n'))
            self.assertEqual(db.execute("SELECT COUNT(*) FROM quota_events").fetchone(), (0,))
            self.assertEqual(db.execute("SELECT COUNT(*) FROM observations").fetchone(), (0,))
