"""Unit tests for HybridStore.accept_batch using an in-memory ClickHouse fake."""

import hashlib
import re
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from test_hub_store import TS, call

from erg import (
    delivery_protocol,
    hub_backend,
    hub_clickhouse,
    hub_fields,
    hub_hybrid,
    hub_meta,
    unified,
)
from erg.hub_fields import HubError


class FakeClickHouse:
    """In-memory ReplacingMergeTree(ver) fake for unit-testing HybridStore without a server."""

    database = "erg_hub"
    table = "calls"

    def __init__(self):
        self.rows = []  # All inserted CallRows (preserving history before FINAL).
        self.fail_insert = False
        self.closed = False

    def ensure_schema(self):
        pass

    def ping(self):
        return not self.fail_insert

    def insert_calls(self, rows, *, async_insert=True):
        if self.fail_insert:
            raise HubError(503, "unavailable")
        self.rows.extend(rows)
        return len(rows)

    def _final_rows(self):
        latest = {}
        for row in self.rows:
            pk = (row.session, row.call_key, row.computer)
            prev = latest.get(pk)
            if prev is None or row.ver >= prev.ver:
                latest[pk] = row
        return list(latest.values())

    def query_calls(self, where_sql):
        final = self._final_rows()
        hexes = re.findall(r"unhex\('([0-9a-f]{64})'\)", where_sql)
        if hexes:
            wanted = {bytes.fromhex(h) for h in hexes}
            return [r for r in final if r.call_key in wanted]
        m = re.match(r"session = (\d+) AND computer = (\d+) AND model = (\d+)", where_sql)
        if m:
            s, c, mod = (int(m.group(1)), int(m.group(2)), int(m.group(3)))
            return [r for r in final if (r.session, r.computer, r.model) == (s, c, mod)]
        return final

    def query_tsv(self, sql):
        m = re.search(r"session = (\d+) AND computer = (\d+) AND model != (\d+)", sql)
        if not m:
            return []
        s, c, mod = (int(m.group(1)), int(m.group(2)), int(m.group(3)))
        models = sorted(
            {
                r.model
                for r in self._final_rows()
                if r.session == s and r.computer == c and r.model != mod
            }
        )
        return [[str(mid)] for mid in models]

    def close(self):
        self.closed = True


def _make_batch(enrollment, machine, events, *, start_seq=1, gen=1, revisions=None):
    items = []
    for offset, event in enumerate(events):
        seq = start_seq + offset
        rev = revisions[offset] if revisions else seq
        identity, _, kind, ts, payload, chash = unified.normalize(machine, event)
        rec = hub_fields.reduce_observation(
            dict(
                event_id=identity,
                machine=machine,
                kind=kind,
                ts=ts,
                payload=payload,
                content_hash=chash,
                seq=rev,
            ),
            machine,
        )
        items.extend(delivery_protocol.record_items(rec, seq))
    raw = delivery_protocol.batch(
        dict(enrollment_id=enrollment, installation_id=machine, destination_generation=str(gen)),
        items,
    )
    return raw, delivery_protocol.digest(raw)


class HybridIngestTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        guard = patch.object(
            hub_meta.shutil, "disk_usage", return_value=type("Disk", (), {"free": 9_000_000_000})()
        )
        guard.start()
        self.addCleanup(guard.stop)
        self.ch = FakeClickHouse()
        self.store = hub_hybrid.HybridStore(self.root / "meta.db", self.ch)
        self.store.initialize()
        self.addCleanup(self.store.close)
        self.enrollment = hub_fields.new_machine_id()
        self.machine = hub_fields.new_machine_id()

    def test_satisfies_protocol_and_ingests_binary_calls_with_receipt_replay(self):
        self.assertIsInstance(self.store, hub_backend.HubStore)
        raw, digest = _make_batch(
            self.enrollment, self.machine, [call("x:00000000-0000-4000-8000-000000000001")]
        )
        receipt = self.store.accept_batch(
            raw, digest, enrollment=self.enrollment, machine=self.machine, generation=1
        )
        self.assertEqual(receipt["materialized_through"], 1)
        self.assertEqual(self.store.delivery_status(self.machine, 1), 1)
        self.assertEqual(len(self.ch.rows), 1)
        self.assertEqual(len(self.ch.rows[0].call_key), 32)
        self.assertEqual(len(self.ch.rows[0].content_hash), 32)
        self.assertEqual(self.store.health()["status"], "ok")

        # Exact batch replay returns same receipt without a second ClickHouse insert.
        replay = self.store.accept_batch(
            raw, digest, enrollment=self.enrollment, machine=self.machine, generation=1
        )
        self.assertEqual(replay, receipt)
        self.assertEqual(len(self.ch.rows), 1)

    def test_crash_between_clickhouse_insert_and_meta_commit_replays_idempotently(self):
        raw, digest = _make_batch(
            self.enrollment,
            self.machine,
            [
                call("x:00000000-0000-4000-8000-000000000011"),
                call("x:00000000-0000-4000-8000-000000000012", out=9),
            ],
        )
        with patch.object(
            self.store.meta, "record_receipt", side_effect=RuntimeError("simulated crash")
        ):
            with self.assertRaises(RuntimeError):
                self.store.accept_batch(
                    raw, digest, enrollment=self.enrollment, machine=self.machine, generation=1
                )
        # ClickHouse already has the 2 rows, while meta.db rolled back delivered_through and receipt.
        self.assertEqual(len(self.ch._final_rows()), 2)
        self.assertEqual(self.store.delivery_status(self.machine, 1), 0)

        # Sender replays the exact same batch: idempotent, no duplicate ClickHouse rows, receipt commits.
        receipt = self.store.accept_batch(
            raw, digest, enrollment=self.enrollment, machine=self.machine, generation=1
        )
        self.assertEqual(receipt["materialized_through"], 2)
        self.assertEqual(self.store.delivery_status(self.machine, 1), 2)
        self.assertEqual(len(self.ch._final_rows()), 2)
        self.assertEqual(len(self.ch.rows), 2)

    def test_conflicting_duplicate_and_closed_call_and_cross_computer_apart(self):
        uid = "x:00000000-0000-4000-8000-000000000021"
        raw1, dig1 = _make_batch(
            self.enrollment, self.machine, [call(uid, out=5)], start_seq=1, revisions=[1]
        )
        self.store.accept_batch(
            raw1, dig1, enrollment=self.enrollment, machine=self.machine, generation=1
        )

        # Same (gen=1, rev=1) with different content_hash -> 409 conflict, nothing written.
        raw_bad, dig_bad = _make_batch(
            self.enrollment, self.machine, [call(uid, out=99)], start_seq=2, revisions=[1]
        )
        with self.assertRaises(HubError) as conflict:
            self.store.accept_batch(
                raw_bad, dig_bad, enrollment=self.enrollment, machine=self.machine, generation=1
            )
        self.assertEqual((conflict.exception.status, conflict.exception.code), (409, "conflict"))
        self.assertEqual(self.store.delivery_status(self.machine, 1), 1)
        self.assertEqual(len(self.ch.rows), 1)

        # Closed call is acknowledged, skipped from ClickHouse, and counted in late_calls.
        closed_uid = "x:00000000-0000-4000-8000-000000000022"
        closed_key = hashlib.sha256(f"codex\0{closed_uid}".encode()).digest()
        with self.store.meta.write() as db:
            db.execute("INSERT INTO closed_calls VALUES(?)", (closed_key,))
        raw_late, dig_late = _make_batch(
            self.enrollment, self.machine, [call(closed_uid, out=7)], start_seq=2
        )
        self.store.accept_batch(
            raw_late, dig_late, enrollment=self.enrollment, machine=self.machine, generation=1
        )
        self.assertEqual(len(self.ch.rows), 1)
        with self.store.meta.readonly() as db:
            self.assertEqual(
                db.execute("SELECT calls,out FROM late_calls WHERE id=1").fetchone(), (1, "7")
            )

        # Second computer reports same call_key in a different session -> apart=1 on incoming row.
        other_enroll, other_mach = hub_fields.new_machine_id(), hub_fields.new_machine_id()
        raw_other, dig_other = _make_batch(
            other_enroll,
            other_mach,
            [dict(call(uid, out=5), session="00000000-0000-4000-8000-000000000099")],
            start_seq=1,
        )
        self.store.accept_batch(
            raw_other, dig_other, enrollment=other_enroll, machine=other_mach, generation=1
        )
        self.assertEqual(self.ch.rows[-1].apart, 1)
        self.assertEqual(self.ch.rows[-1].ver, hub_clickhouse.version_key(1, 1))

    def test_clickhouse_failure_leaves_meta_unchanged_for_retry(self):
        raw, digest = _make_batch(
            self.enrollment, self.machine, [call("x:00000000-0000-4000-8000-000000000031")]
        )
        self.ch.fail_insert = True
        with self.assertRaises(HubError) as err:
            self.store.accept_batch(
                raw, digest, enrollment=self.enrollment, machine=self.machine, generation=1
            )
        self.assertEqual((err.exception.status, err.exception.code), (503, "unavailable"))
        self.assertEqual(self.store.delivery_status(self.machine, 1), 0)
        self.ch.fail_insert = False
        self.assertEqual(
            self.store.accept_batch(
                raw, digest, enrollment=self.enrollment, machine=self.machine, generation=1
            )["materialized_through"],
            1,
        )
        self.assertEqual(self.store.delivery_status(self.machine, 1), 1)
        _ = TS
