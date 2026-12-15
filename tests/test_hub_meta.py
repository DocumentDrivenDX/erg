"""Unit tests for the tiny SQLite meta.db store (erg/hub_meta.py)."""

import hashlib
import sqlite3
import tempfile
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

from test_hub_store import TS, job

from erg import hub_fields, hub_meta, hub_prices
from erg.hub_fields import HubError


class MetaStoreTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "meta.db"
        guard = patch.object(
            hub_meta.shutil, "disk_usage", return_value=type("Disk", (), {"free": 9_000_000_000})()
        )
        guard.start()
        self.addCleanup(guard.stop)
        self.meta = hub_meta.MetaStore(self.path)
        self.meta.initialize()
        self.addCleanup(self.meta.close)

    def test_schema_omits_calls_and_session_totals_and_uses_small_wal_defaults(self):
        with self.meta.readonly() as db:
            tables = {
                row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")
            }
        self.assertNotIn("calls", tables)
        self.assertNotIn("session_totals", tables)
        self.assertTrue(
            {
                "computers",
                "receipts",
                "hub_jobs",
                "hub_reviews",
                "closed_calls",
                "hub_closing",
                "hub_state",
                "pending_batches",
            }
            <= tables
        )
        review_cols = [row[1] for row in self.meta.db.execute("PRAGMA table_info(review_prices)")]
        self.assertEqual(
            review_cols, ["call_key", "computer", "content_hash", "low", "high", "models"]
        )
        self.assertEqual(self.meta.db.execute("PRAGMA cache_size").fetchone()[0], -8192)
        self.assertEqual(self.meta.db.execute("PRAGMA wal_autocheckpoint").fetchone()[0], 1000)
        self.assertEqual(self.meta.db.execute("PRAGMA user_version").fetchone()[0], 4)

        for legacy_version in (1, 2, 3):
            other = Path(self.path).with_name(f"wrong-{legacy_version}.db")
            with sqlite3.connect(other) as raw:
                raw.execute("CREATE TABLE legacy(id INTEGER)")
                raw.execute(f"PRAGMA user_version={legacy_version}")
            bad = hub_meta.MetaStore(other)
            self.addCleanup(bad.close)
            with self.assertRaises(ValueError):
                bad.initialize()

    def test_work_revisions_immutability_and_settled_job_conflict(self):
        rec = job()
        self.assertEqual(self.meta.accept_work([rec]), {"stored": 1, "unchanged": 0, "older": 0})
        self.assertEqual(self.meta.accept_work([rec]), {"stored": 0, "unchanged": 1, "older": 0})
        rev2 = dict(rec, revision=2, outcome="finished", finished_at=TS + 60)
        self.assertEqual(self.meta.accept_work([rev2]), {"stored": 1, "unchanged": 0, "older": 0})
        self.assertEqual(self.meta.accept_work([rec]), {"stored": 0, "unchanged": 0, "older": 1})

        # Same revision with changed field -> 409; higher revision changing immutable agent -> 409.
        with self.assertRaises(HubError) as same_rev:
            self.meta.accept_work([dict(rev2, finished_at=TS + 90)])
        self.assertEqual(same_rev.exception.status, 409)
        with self.assertRaises(HubError) as immutable:
            self.meta.accept_work([dict(rev2, revision=3, agent="claude")])
        self.assertEqual(immutable.exception.status, 409)

        # Settled job cannot change, while reviews still update.
        with self.meta.write() as db:
            db.execute(
                "INSERT INTO closed_jobs VALUES(?,1,'1','0','0','1',0,0,1,0,'0.01','0.01')",
                (rec["job_id"],),
            )
        with self.assertRaises(HubError) as settled:
            self.meta.accept_work([dict(rev2, revision=3, finished_at=TS + 120)])
        self.assertEqual(settled.exception.status, 409)
        review = dict(
            type="review",
            job_id=rec["job_id"],
            round=1,
            revision=1,
            verdict="pass",
            reviewed_at=TS + 200,
        )
        self.assertEqual(self.meta.accept_work([review])["stored"], 1)

    def test_receipts_delivery_status_closed_calls_and_session_parent_consensus(self):
        machine = hub_fields.new_machine_id()
        batch_id = uuid.uuid4().bytes
        digest = hashlib.sha256(b"batch-1").digest()
        self.assertEqual(self.meta.delivery_status(machine, 1), 0)
        with self.meta.write() as db:
            cid, through = self.meta.computer_state(db, machine, 1)
            self.assertEqual((cid, through), (None, 0))
            cid = self.meta.ensure_computer(db, machine, 1, 50)
            self.meta.record_receipt(db, cid, 1, batch_id, digest, 1, 50)
            self.assertTrue(self.meta.check_receipt(db, cid, 1, batch_id, digest))
            with self.assertRaises(HubError) as conflict:
                self.meta.check_receipt(db, cid, 1, batch_id, hashlib.sha256(b"other").digest())
            self.assertEqual(conflict.exception.status, 409)
            self.assertEqual(self.meta.computer_state(db, machine, 2), (cid, 0))
            self.meta.ensure_computer(db, machine, 2, 10)
            with self.assertRaises(HubError) as stale_gen:
                self.meta.computer_state(db, machine, 1)
            self.assertEqual(
                (stale_gen.exception.status, stale_gen.exception.code), (409, "resync_required")
            )
        self.assertEqual(self.meta.delivery_status(machine, 2), 10)

        # Closed keys + session parent consensus (agree -> parent; disagree -> None) + closing state.
        k1, k2 = hashlib.sha256(b"k1").digest(), hashlib.sha256(b"k2").digest()
        with self.meta.write() as db:
            db.execute("INSERT INTO closed_calls VALUES(?)", (k1,))
            self.assertEqual(self.meta.closed_keys(db, [k1, k2]), {k1})
            p1 = self.meta.ensure_session(db, "codex", "00000000-0000-4000-8000-000000000001")
            p2 = self.meta.ensure_session(db, "codex", "00000000-0000-4000-8000-000000000002")
            child = self.meta.ensure_session(db, "codex", "00000000-0000-4000-8000-000000000003")
            self.meta.upsert_session_copy(db, child, 1, 1, 1, k1, p1)
            self.assertEqual(
                db.execute("SELECT parent FROM sessions WHERE id=?", (child,)).fetchone()[0], p1
            )
            self.meta.upsert_session_copy(db, child, 2, 1, 1, k2, p2)
            self.assertIsNone(
                db.execute("SELECT parent FROM sessions WHERE id=?", (child,)).fetchone()[0]
            )
            self.assertIsNotNone(self.meta.ensure_model(db, "other", hub_prices.load()))
            self.meta.add_late(db, 2, 10, 5, 0, 3)
            self.meta.record_closing_run(db, TS, 4)
            self.assertEqual(self.meta.closing_state(db)["last_closed_groups"], 4)
        self.meta.set_closing_enabled(False)
        with self.meta.readonly() as db:
            self.assertFalse(self.meta.closing_state(db)["enabled"])
            self.assertEqual(db.execute("SELECT calls FROM late_calls WHERE id=1").fetchone()[0], 2)

    def test_allocate_ver_and_pending_batch_persistence(self):
        batch_id = uuid.uuid4().bytes
        digest = hashlib.sha256(b"pending-1").digest()
        enroll = hub_fields.new_machine_id()
        with self.meta.write() as db:
            cid = self.meta.ensure_computer(db, hub_fields.new_machine_id(), 0, 0)
            cid2 = self.meta.ensure_computer(db, hub_fields.new_machine_id(), 0, 0)
            self.assertEqual(self.meta.allocate_ver(db), 1)
            self.assertEqual(self.meta.allocate_ver(db, count=2), 2)
            self.assertEqual(self.meta.allocate_ver(db, min_ver=10), 10)
            self.assertEqual(self.meta.allocate_ver(db), 11)
            self.assertIsNone(self.meta.pending_batch(db, None))
            self.assertIsNone(self.meta.pending_batch(db, cid))
            self.assertFalse(self.meta.has_pending_batch(db, None))
            self.assertFalse(self.meta.has_pending_batch(db, cid))
            self.assertEqual(self.meta.pending_computers(db), [])
            self.assertEqual(self.meta.pending_summary(db), (0, 0))
            self.meta.set_pending_batch(
                db,
                cid,
                enroll,
                1,
                batch_id,
                digest,
                1,
                3,
                {9, 4},
                b"raw1",
                b"undo1",
                query_ids=["q1"],
                attempted=b"att1",
            )
            self.meta.set_pending_batch(
                db, cid2, enroll, 2, batch_id, digest, 1, 1, {7}, b"raw2", b"undo2"
            )
            self.meta.update_pending_writes(db, cid, ["q1", "q2"], b"att2")
            self.meta.set_pending_error(db, cid, "ValueError: bad")
            self.assertTrue(self.meta.has_pending_batch(db, cid))
            self.assertEqual(self.meta.pending_computers(db), [cid, cid2])
            self.assertEqual(self.meta.pending_summary(db), (2, 1))
            self.assertEqual(
                self.meta.pending_discard_info(db, cid), (b"undo1", ["q1", "q2"], b"att2")
            )
            self.assertEqual(
                self.meta.pending_batch(db, cid),
                dict(
                    computer=cid,
                    enrollment=enroll,
                    generation=1,
                    batch_id=batch_id,
                    digest=digest,
                    first=1,
                    last=3,
                    touched_sessions={4, 9},
                    payload=b"raw1",
                    undo=b"undo1",
                    query_ids=["q1", "q2"],
                    attempted=b"att2",
                    last_error="ValueError: bad",
                ),
            )
            self.assertEqual(
                self.meta.pending_batch(db, cid2),
                dict(
                    computer=cid2,
                    enrollment=enroll,
                    generation=2,
                    batch_id=batch_id,
                    digest=digest,
                    first=1,
                    last=1,
                    touched_sessions={7},
                    payload=b"raw2",
                    undo=b"undo2",
                    query_ids=[],
                    attempted=b"",
                    last_error=None,
                ),
            )
            db.execute(
                "UPDATE pending_batches SET touched_sessions='{bad' WHERE computer=?", (cid,)
            )
            self.assertEqual(self.meta.pending_computers(db), [cid, cid2])
            self.assertEqual(self.meta.pending_summary(db), (2, 1))
            self.assertEqual(
                self.meta.pending_discard_info(db, cid), (b"undo1", ["q1", "q2"], b"att2")
            )
            with self.assertRaises(ValueError):
                self.meta.pending_batch(db, cid)
            db.execute(
                "UPDATE pending_batches SET touched_sessions='[1]', query_ids='[1]' WHERE computer=?",
                (cid,),
            )
            with self.assertRaises(ValueError):
                self.meta.pending_batch(db, cid)
            with self.assertRaises(ValueError):
                self.meta.pending_discard_info(db, cid)
            self.meta.clear_pending_batch(db, cid)
            self.assertIsNone(self.meta.pending_batch(db, cid))
            self.assertEqual(self.meta.pending_computers(db), [cid2])
