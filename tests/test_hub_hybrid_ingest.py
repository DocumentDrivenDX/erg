"""Unit tests for HybridStore.accept_batch using an in-memory ClickHouse fake."""

import hashlib
import re
import tempfile
import threading
import time
import tracemalloc
import unittest
import zlib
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
        self.tsv_params = []
        self.query_ids = []
        self.settled_calls = []
        self.unkillable_queries = set()
        self.fail_insert = False
        self.fail_settle = False
        self.closed = False

    def ensure_schema(self):
        pass

    def ping(self):
        return not self.fail_insert

    def insert_calls(self, rows, *, async_insert=True, query_id=None):
        if query_id is not None:
            self.query_ids.append(query_id)
        if self.fail_insert:
            raise HubError(503, "unavailable")
        self.rows.extend(rows)
        return len(rows)

    def settle_queries(self, query_ids):
        self.settled_calls.append(list(query_ids))
        if self.fail_settle:
            raise HubError(503, "unavailable")
        return sorted(q for q in dict.fromkeys(query_ids) if q in self.unkillable_queries)

    def _final_rows(self, *, include_deleted=False, per_partition=True):
        latest = {}
        for row in self.rows:
            pk = (
                (
                    hub_clickhouse.partition_key(row.ts),
                    row.session,
                    row.call_key,
                    row.computer,
                )
                if per_partition
                else (row.session, row.call_key, row.computer)
            )
            prev = latest.get(pk)
            if prev is None or row.ver >= prev.ver:
                latest[pk] = row
        rows = list(latest.values())
        if not include_deleted:
            rows = [r for r in rows if r.is_deleted == 0]
        return rows

    def query_calls(self, where_sql, *, include_deleted=False):
        per_partition = (
            getattr(hub_clickhouse, "FINAL_READ_PARAMS", {}).get(
                "do_not_merge_across_partitions_select_final"
            )
            == "1"
        )
        final = self._final_rows(include_deleted=include_deleted, per_partition=per_partition)
        hexes = re.findall(r"unhex\('([0-9a-f]{64})'\)", where_sql)
        if hexes:
            wanted = {bytes.fromhex(h) for h in hexes}
            return [r for r in final if r.call_key in wanted]
        m = re.search(r"session = (\d+) AND computer = (\d+) AND model = (\d+)", where_sql)
        if m:
            s, c, mod = (int(m.group(1)), int(m.group(2)), int(m.group(3)))
            return [r for r in final if (r.session, r.computer, r.model) == (s, c, mod)]
        return final

    def query_tsv(self, sql, *, params=None):
        self.tsv_params.append(dict(params or {}))
        m = re.search(r"session = (\d+) AND computer = (\d+) AND model != (\d+)", sql)
        if not m:
            return []
        s, c, mod = (int(m.group(1)), int(m.group(2)), int(m.group(3)))
        include_deleted = "is_deleted = 0" not in sql
        per_partition = (params or {}).get("do_not_merge_across_partitions_select_final") == "1"
        models = sorted(
            {
                r.model
                for r in self._final_rows(
                    include_deleted=include_deleted, per_partition=per_partition
                )
                if r.session == s and r.computer == c and r.model != mod
            }
        )
        return [[str(mid)] for mid in models]

    def close(self):
        self.closed = True


def _make_batch(enrollment, machine, events, *, start_seq=1, gen=1, revisions=None, batch_id=None):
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
        batch_id=batch_id,
    )
    return raw, delivery_protocol.digest(raw)


def _review_card():
    return {
        "reviewer_valuation": "observed_parent_model_range.v1",
        "entries": [
            {
                "model": "gpt-5.5",
                "as_of": "2026-01-01",
                "source": "fixture",
                "input": 1,
                "cache_read": 0,
                "output": 2,
            }
        ],
    }


def _session_event(tool, session, parent_session=None, ts=TS):
    ev = dict(t="session", uid=f"{tool}:{session}", ts=ts, tool=tool, session=session)
    if parent_session is not None:
        ev["parent_session"] = parent_session
    return ev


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
        live = self.ch._final_rows()
        self.assertEqual(sorted(r.apart for r in live), [1, 1])
        self.assertTrue(all(r.ver >= 1 for r in live))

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

    def test_session_move_and_month_move_replace_old_row_and_heal_on_replay(self):
        s1 = "00000000-0000-4000-8000-000000000101"
        s2 = "00000000-0000-4000-8000-000000000102"
        jan_ts = 1769903900  # 2026-01-31 UTC
        feb_ts = 1769904100  # 2026-02-01 UTC
        uid = "x:00000000-0000-4000-8000-000000000100"

        raw1, dig1 = _make_batch(
            self.enrollment,
            self.machine,
            [dict(call(uid, out=5), session=s1, ts=jan_ts)],
            start_seq=1,
            revisions=[1],
        )
        self.store.accept_batch(
            raw1, dig1, enrollment=self.enrollment, machine=self.machine, generation=1
        )
        self.assertEqual(len(self.ch._final_rows()), 1)

        # Move to another session and another UTC month -> old row tombstoned, 1 live row.
        raw2, dig2 = _make_batch(
            self.enrollment,
            self.machine,
            [dict(call(uid, out=6), session=s2, ts=feb_ts)],
            start_seq=2,
            revisions=[2],
        )
        self.store.accept_batch(
            raw2, dig2, enrollment=self.enrollment, machine=self.machine, generation=1
        )
        live = self.ch._final_rows()
        self.assertEqual(len(live), 1)
        self.assertEqual((live[0].out, live[0].ts), (6, feb_ts))

        # Move back to s1/jan_ts, simulating a partial write that dropped the tombstone before crash.
        raw3, dig3 = _make_batch(
            self.enrollment,
            self.machine,
            [dict(call(uid, out=7), session=s1, ts=jan_ts)],
            start_seq=3,
            revisions=[3],
        )
        orig_insert = self.ch.insert_calls

        def partial_insert(rows, *, async_insert=True, query_id=None):
            live_only = [r for r in rows if r.is_deleted == 0]
            orig_insert(live_only, async_insert=async_insert, query_id=query_id)
            raise HubError(503, "unavailable")

        with patch.object(self.ch, "insert_calls", side_effect=partial_insert):
            with self.assertRaises(HubError):
                self.store.accept_batch(
                    raw3, dig3, enrollment=self.enrollment, machine=self.machine, generation=1
                )
        self.assertEqual(len(self.ch._final_rows()), 2)

        # Replay heals the partial write by emitting the tombstone for the stale row.
        self.store.accept_batch(
            raw3, dig3, enrollment=self.enrollment, machine=self.machine, generation=1
        )
        live = self.ch._final_rows()
        self.assertEqual(len(live), 1)
        self.assertEqual((live[0].out, live[0].ts), (7, jan_ts))

    def test_same_session_month_move_and_tombstone_only_crash_and_final_setting(self):
        s1 = "00000000-0000-4000-8000-000000000111"
        child = "00000000-0000-4000-8000-000000000112"
        jan_ts = 1769903900  # 2026-01-31 UTC
        feb_ts = 1769904100  # 2026-02-01 UTC
        uid = "x:00000000-0000-4000-8000-000000000110"
        uid_key = hub_hybrid._call_key("codex", uid)
        rev_uid = "x:00000000-0000-4000-8000-000000000113"
        card = _review_card()

        def live_for_uid(*, per_partition=True):
            return [
                r for r in self.ch._final_rows(per_partition=per_partition) if r.call_key == uid_key
            ]

        r1, d1 = _make_batch(
            self.enrollment,
            self.machine,
            [
                _session_event("codex", child, parent_session=s1),
                dict(call(uid, out=5), session=s1, ts=jan_ts, model="gpt-5.5"),
                dict(call(rev_uid, out=10), session=child, model="codex-auto-review", fresh_in=0),
            ],
            start_seq=1,
            revisions=[1, 1, 1],
        )
        self.store.accept_batch(
            r1, d1, enrollment=self.enrollment, machine=self.machine, generation=1, card=card
        )
        self.assertEqual(
            self.ch.tsv_params[-1].get("do_not_merge_across_partitions_select_final"), "1"
        )
        with self.store.meta.readonly() as db:
            self.assertEqual(
                db.execute("SELECT low,high FROM review_prices").fetchall(), [("20", "20")]
            )

        # Same-session cross-month move: tombstone and live row have distinct ver (live > tomb).
        r2, d2 = _make_batch(
            self.enrollment,
            self.machine,
            [dict(call(uid, out=6), session=s1, ts=feb_ts, model="gpt-5.5")],
            start_seq=4,
            revisions=[2],
        )
        self.store.accept_batch(
            r2, d2, enrollment=self.enrollment, machine=self.machine, generation=1, card=card
        )
        self.assertEqual(len(live_for_uid(per_partition=True)), 1)
        self.assertEqual(len(live_for_uid(per_partition=False)), 1)
        live = live_for_uid(per_partition=True)[0]
        tomb = max((r for r in self.ch.rows if r.is_deleted == 1), key=lambda r: r.ver)
        self.assertEqual((live.out, live.ts), (6, feb_ts))
        self.assertGreater(live.ver, tomb.ver)

        # Same-session month move back to Jan with live-only crash, then replay.
        r3, d3 = _make_batch(
            self.enrollment,
            self.machine,
            [dict(call(uid, out=7), session=s1, ts=jan_ts, model="gpt-5.5")],
            start_seq=5,
            revisions=[3],
        )
        orig_insert = self.ch.insert_calls

        def live_only_insert(rows, *, async_insert=True, query_id=None):
            orig_insert(
                [r for r in rows if r.is_deleted == 0], async_insert=async_insert, query_id=query_id
            )
            raise HubError(503, "unavailable")

        with patch.object(self.ch, "insert_calls", side_effect=live_only_insert):
            with self.assertRaises(HubError):
                self.store.accept_batch(
                    r3,
                    d3,
                    enrollment=self.enrollment,
                    machine=self.machine,
                    generation=1,
                    card=card,
                )
        self.assertEqual(len(live_for_uid(per_partition=True)), 2)

        self.store.accept_batch(
            r3, d3, enrollment=self.enrollment, machine=self.machine, generation=1, card=card
        )
        self.assertEqual(len(live_for_uid(per_partition=True)), 1)
        self.assertEqual(len(live_for_uid(per_partition=False)), 1)
        live = live_for_uid(per_partition=True)[0]
        tomb = max((r for r in self.ch.rows if r.is_deleted == 1), key=lambda r: r.ver)
        self.assertEqual((live.out, live.ts), (7, jan_ts))
        self.assertGreater(live.ver, tomb.ver)

        # Same-session month move to Feb with tombstone-only crash, then replay.
        r4, d4 = _make_batch(
            self.enrollment,
            self.machine,
            [dict(call(uid, out=8), session=s1, ts=feb_ts, model="gpt-5.5")],
            start_seq=6,
            revisions=[4],
        )

        def tombstone_only_insert(rows, *, async_insert=True, query_id=None):
            orig_insert(
                [r for r in rows if r.is_deleted == 1], async_insert=async_insert, query_id=query_id
            )
            raise HubError(503, "unavailable")

        with patch.object(self.ch, "insert_calls", side_effect=tombstone_only_insert):
            with self.assertRaises(HubError):
                self.store.accept_batch(
                    r4,
                    d4,
                    enrollment=self.enrollment,
                    machine=self.machine,
                    generation=1,
                    card=card,
                )
        self.assertEqual(len(live_for_uid(per_partition=True)), 0)

        self.store.accept_batch(
            r4, d4, enrollment=self.enrollment, machine=self.machine, generation=1, card=card
        )
        self.assertEqual(len(live_for_uid(per_partition=True)), 1)
        self.assertEqual(len(live_for_uid(per_partition=False)), 1)
        live = live_for_uid(per_partition=True)[0]
        self.assertEqual((live.out, live.ts), (8, feb_ts))

    def test_peer_apart_reconciles_both_directions_and_on_replay(self):
        s1 = "00000000-0000-4000-8000-000000000201"
        s2 = "00000000-0000-4000-8000-000000000202"
        uid = "x:00000000-0000-4000-8000-000000000200"
        other_enroll, other_mach = hub_fields.new_machine_id(), hub_fields.new_machine_id()

        r1, d1 = _make_batch(
            self.enrollment, self.machine, [dict(call(uid, out=5), session=s1)], start_seq=1
        )
        self.store.accept_batch(
            r1, d1, enrollment=self.enrollment, machine=self.machine, generation=1
        )
        self.assertEqual([r.apart for r in self.ch._final_rows()], [0])

        # Second computer reports same call_key in s2 -> both live copies reconcile 0 -> 1.
        r2, d2 = _make_batch(other_enroll, other_mach, [dict(call(uid, out=5), session=s2)])
        self.store.accept_batch(r2, d2, enrollment=other_enroll, machine=other_mach, generation=1)
        self.assertEqual(sorted(r.apart for r in self.ch._final_rows()), [1, 1])

        # Second computer moves its copy back into s1 -> both live copies reconcile 1 -> 0.
        r3, d3 = _make_batch(
            other_enroll, other_mach, [dict(call(uid, out=5), session=s1)], start_seq=2
        )
        self.store.accept_batch(r3, d3, enrollment=other_enroll, machine=other_mach, generation=1)
        self.assertEqual(sorted(r.apart for r in self.ch._final_rows()), [0, 0])

        # Partial write drops peer A's 0->1 update before crash; replay reconciles peer A to 1.
        r4, d4 = _make_batch(
            other_enroll, other_mach, [dict(call(uid, out=5), session=s2)], start_seq=3
        )
        orig_insert = self.ch.insert_calls

        def drop_peer_update(rows, *, async_insert=True, query_id=None):
            only_comp2 = [r for r in rows if r.computer == 2]
            orig_insert(only_comp2, async_insert=async_insert, query_id=query_id)
            raise HubError(503, "unavailable")

        with patch.object(self.ch, "insert_calls", side_effect=drop_peer_update):
            with self.assertRaises(HubError):
                self.store.accept_batch(
                    r4, d4, enrollment=other_enroll, machine=other_mach, generation=1
                )
        self.assertEqual(sorted(r.apart for r in self.ch._final_rows()), [0, 1])

        self.store.accept_batch(r4, d4, enrollment=other_enroll, machine=other_mach, generation=1)
        self.assertEqual(sorted(r.apart for r in self.ch._final_rows()), [1, 1])

    def test_priced_revision_crash_and_leaving_reviewer_model_invalidate_stale_review_prices(self):
        parent = "00000000-0000-4000-8000-000000000301"
        child = "00000000-0000-4000-8000-000000000302"
        rev_uid = "x:00000000-0000-4000-8000-000000000303"
        card = _review_card()
        rev_ev1 = dict(call(rev_uid, out=10), session=child, model="codex-auto-review", fresh_in=0)
        r1, d1 = _make_batch(
            self.enrollment,
            self.machine,
            [
                _session_event("codex", child, parent_session=parent),
                dict(
                    call("x:00000000-0000-4000-8000-000000000304", out=1),
                    session=parent,
                    model="gpt-5.5",
                ),
                rev_ev1,
            ],
            start_seq=1,
        )
        self.store.accept_batch(
            r1, d1, enrollment=self.enrollment, machine=self.machine, generation=1, card=card
        )
        with self.store.meta.readonly() as db:
            saved = db.execute("SELECT low,high FROM review_prices").fetchall()
        self.assertEqual(saved, [("20", "20")])

        # Revise review call (out=100 -> price 200), crash before meta commit, then replay.
        rev_ev2 = dict(rev_ev1, out=100)
        r2, d2 = _make_batch(self.enrollment, self.machine, [rev_ev2], start_seq=4, revisions=[4])
        with patch.object(self.store.meta, "record_receipt", side_effect=RuntimeError("crash")):
            with self.assertRaises(RuntimeError):
                self.store.accept_batch(
                    r2,
                    d2,
                    enrollment=self.enrollment,
                    machine=self.machine,
                    generation=1,
                    card=card,
                )
        self.store.accept_batch(
            r2, d2, enrollment=self.enrollment, machine=self.machine, generation=1, card=card
        )
        with self.store.meta.readonly() as db:
            saved = db.execute("SELECT low,high FROM review_prices").fetchall()
        self.assertEqual(saved, [("200", "200")])

        # Revise call away from reviewer model, crash before meta commit, then replay -> purged.
        rev_ev3 = dict(rev_ev2, model="gpt-5.5")
        r3, d3 = _make_batch(self.enrollment, self.machine, [rev_ev3], start_seq=5, revisions=[5])
        with patch.object(self.store.meta, "record_receipt", side_effect=RuntimeError("crash")):
            with self.assertRaises(RuntimeError):
                self.store.accept_batch(
                    r3,
                    d3,
                    enrollment=self.enrollment,
                    machine=self.machine,
                    generation=1,
                    card=card,
                )
        self.store.accept_batch(
            r3, d3, enrollment=self.enrollment, machine=self.machine, generation=1, card=card
        )
        with self.store.meta.readonly() as db:
            self.assertEqual(db.execute("SELECT count(*) FROM review_prices").fetchone()[0], 0)

    def test_competing_batch_rejected_until_pending_batch_finishes(self):
        raw_a, dig_a = _make_batch(
            self.enrollment,
            self.machine,
            [
                call("x:00000000-0000-4000-8000-000000000401", out=5),
                call("x:00000000-0000-4000-8000-000000000402", out=6),
            ],
            start_seq=1,
        )
        batch_a_id = delivery_protocol.decode(raw_a)["batch_id"]
        with patch.object(self.store.meta, "record_receipt", side_effect=RuntimeError("crash")):
            with self.assertRaises(RuntimeError):
                self.store.accept_batch(
                    raw_a, dig_a, enrollment=self.enrollment, machine=self.machine, generation=1
                )

        with self.store.meta.readonly() as db:
            rows = db.execute(
                "SELECT computer,length(payload),length(undo) FROM pending_batches"
            ).fetchall()
        self.assertEqual(len(rows), 1)
        self.assertLessEqual(rows[0][1], delivery_protocol.MAX_BATCH + 1)
        self.assertLessEqual(rows[0][2], hub_hybrid.MAX_UNDO_BYTES + 1)

        # Different batch reusing seq=1 triggers recovery of Batch A first, then 409 resync_required.
        raw_b, dig_b = _make_batch(
            self.enrollment,
            self.machine,
            [call("x:00000000-0000-4000-8000-000000000403", out=99)],
            start_seq=1,
        )
        with self.assertRaises(HubError) as err_b:
            self.store.accept_batch(
                raw_b, dig_b, enrollment=self.enrollment, machine=self.machine, generation=1
            )
        self.assertEqual((err_b.exception.status, err_b.exception.code), (409, "resync_required"))
        self.assertEqual(self.store.delivery_status(self.machine, 1), 2)
        self.assertEqual(len(self.ch._final_rows()), 2)

        # Same batch_id with altered payload -> 409 conflict.
        raw_same_id, dig_same_id = _make_batch(
            self.enrollment,
            self.machine,
            [call("x:00000000-0000-4000-8000-000000000403", out=99)],
            start_seq=1,
            batch_id=batch_a_id,
        )
        with self.assertRaises(HubError) as err_id:
            self.store.accept_batch(
                raw_same_id,
                dig_same_id,
                enrollment=self.enrollment,
                machine=self.machine,
                generation=1,
            )
        self.assertEqual((err_id.exception.status, err_id.exception.code), (409, "conflict"))

        # Exact replay of Batch A returns the committed receipt idempotently.
        receipt_a = self.store.accept_batch(
            raw_a, dig_a, enrollment=self.enrollment, machine=self.machine, generation=1
        )
        self.assertEqual(receipt_a["materialized_through"], 2)
        self.assertEqual(len(self.ch._final_rows()), 2)

        # Even if sender NEVER retries a pending batch, a newer generation recovers it and succeeds.
        raw_a2, dig_a2 = _make_batch(
            self.enrollment,
            self.machine,
            [call("x:00000000-0000-4000-8000-000000000403", out=99)],
            start_seq=3,
        )
        with patch.object(self.store.meta, "record_receipt", side_effect=RuntimeError("crash")):
            with self.assertRaises(RuntimeError):
                self.store.accept_batch(
                    raw_a2, dig_a2, enrollment=self.enrollment, machine=self.machine, generation=1
                )

        raw_gen2, dig_gen2 = _make_batch(
            self.enrollment,
            self.machine,
            [call("x:00000000-0000-4000-8000-000000000404", out=11)],
            start_seq=1,
            gen=2,
        )
        receipt_gen2 = self.store.accept_batch(
            raw_gen2, dig_gen2, enrollment=self.enrollment, machine=self.machine, generation=2
        )
        self.assertEqual(receipt_gen2["materialized_through"], 1)
        self.assertEqual(self.store.delivery_status(self.machine, 2), 1)
        self.assertEqual(len(self.ch._final_rows()), 4)
        with self.store.meta.readonly() as db:
            gen1_receipts = db.execute(
                "SELECT first,last FROM receipts WHERE generation=1 ORDER BY first"
            ).fetchall()
        self.assertEqual(gen1_receipts, [(1, 2), (3, 3)])

    def test_pending_batch_recovers_on_startup_and_while_clickhouse_unavailable(self):
        raw_a, dig_a = _make_batch(
            self.enrollment,
            self.machine,
            [
                call("x:00000000-0000-4000-8000-000000000411", out=5),
                call("x:00000000-0000-4000-8000-000000000412", out=6),
            ],
            start_seq=1,
        )
        self.ch.fail_insert = True
        with self.assertRaises(HubError) as err_insert:
            self.store.accept_batch(
                raw_a, dig_a, enrollment=self.enrollment, machine=self.machine, generation=1
            )
        self.assertEqual(
            (err_insert.exception.status, err_insert.exception.code), (503, "unavailable")
        )
        self.assertEqual(self.store.delivery_status(self.machine, 1), 0)
        with self.store.meta.readonly() as db:
            self.assertEqual(db.execute("SELECT count(*) FROM pending_batches").fetchone()[0], 1)

        # While ClickHouse stays unavailable, a newer batch fails 503 during pending recovery.
        raw_gen2, dig_gen2 = _make_batch(
            self.enrollment,
            self.machine,
            [call("x:00000000-0000-4000-8000-000000000413", out=7)],
            start_seq=1,
            gen=2,
        )
        with self.assertRaises(HubError) as err_blocked:
            self.store.accept_batch(
                raw_gen2, dig_gen2, enrollment=self.enrollment, machine=self.machine, generation=2
            )
        self.assertEqual(
            (err_blocked.exception.status, err_blocked.exception.code), (503, "unavailable")
        )

        # Once ClickHouse returns, the newer batch recovers pending Batch A and succeeds.
        self.ch.fail_insert = False
        receipt_gen2 = self.store.accept_batch(
            raw_gen2, dig_gen2, enrollment=self.enrollment, machine=self.machine, generation=2
        )
        self.assertEqual(receipt_gen2["materialized_through"], 1)
        self.assertEqual(self.store.delivery_status(self.machine, 2), 1)
        self.assertEqual(len(self.ch._final_rows()), 3)
        with self.store.meta.readonly() as db:
            gen1_receipts = db.execute(
                "SELECT first,last FROM receipts WHERE generation=1 ORDER BY first"
            ).fetchall()
            self.assertEqual(db.execute("SELECT count(*) FROM pending_batches").fetchone()[0], 0)
        self.assertEqual(gen1_receipts, [(1, 2)])

        # Startup recovery via initialize() commits any pending batch from a second machine.
        e2, m2 = hub_fields.new_machine_id(), hub_fields.new_machine_id()
        raw_m2, dig_m2 = _make_batch(
            e2,
            m2,
            [
                call("x:00000000-0000-4000-8000-000000000414", out=8),
                call("x:00000000-0000-4000-8000-000000000415", out=9),
            ],
            start_seq=1,
        )
        with patch.object(self.store.meta, "record_receipt", side_effect=RuntimeError("crash")):
            with self.assertRaises(RuntimeError):
                self.store.accept_batch(raw_m2, dig_m2, enrollment=e2, machine=m2, generation=1)
        self.assertEqual(self.store.delivery_status(m2, 1), 0)

        restarted = hub_hybrid.HybridStore(self.root / "meta.db", self.ch)
        restarted.initialize()
        self.addCleanup(restarted.close)
        self.assertEqual(restarted.delivery_status(m2, 1), 2)
        with restarted.meta.readonly() as db:
            self.assertEqual(db.execute("SELECT count(*) FROM pending_batches").fetchone()[0], 0)
        raw_m2_next, dig_m2_next = _make_batch(
            e2,
            m2,
            [call("x:00000000-0000-4000-8000-000000000416", out=10)],
            start_seq=3,
        )
        self.assertEqual(
            restarted.accept_batch(
                raw_m2_next, dig_m2_next, enrollment=e2, machine=m2, generation=1
            )["materialized_through"],
            3,
        )
        self.assertEqual(restarted.delivery_status(m2, 1), 3)

    def test_backend_pair_lock_serializes_multiple_hybrid_store_instances(self):
        store2 = hub_hybrid.HybridStore(self.root / "meta.db", self.ch)
        store2.initialize()
        self.addCleanup(store2.close)

        uid = "x:00000000-0000-4000-8000-000000000501"
        s1 = "00000000-0000-4000-8000-000000000502"
        s2 = "00000000-0000-4000-8000-000000000503"
        r1, d1 = _make_batch(self.enrollment, self.machine, [dict(call(uid, out=5), session=s1)])
        e2, m2 = hub_fields.new_machine_id(), hub_fields.new_machine_id()
        r2, d2 = _make_batch(e2, m2, [dict(call(uid, out=5), session=s2)])

        entered = threading.Event()
        orig_insert = self.ch.insert_calls
        guard = threading.Lock()
        active = 0
        max_active = 0

        def tracked_insert(rows, *, async_insert=True, query_id=None):
            nonlocal active, max_active
            with guard:
                active += 1
                max_active = max(max_active, active)
            entered.set()
            time.sleep(0.08)
            try:
                return orig_insert(rows, async_insert=async_insert, query_id=query_id)
            finally:
                with guard:
                    active -= 1

        errors = []

        def run1():
            try:
                self.store.accept_batch(
                    r1, d1, enrollment=self.enrollment, machine=self.machine, generation=1
                )
            except BaseException as exc:  # pragma: no cover - test failure capture
                errors.append(exc)

        def run2():
            try:
                store2.accept_batch(r2, d2, enrollment=e2, machine=m2, generation=1)
            except BaseException as exc:  # pragma: no cover - test failure capture
                errors.append(exc)

        with patch.object(self.ch, "insert_calls", side_effect=tracked_insert):
            t1 = threading.Thread(target=run1)
            t1.start()
            self.assertTrue(entered.wait(timeout=5.0))
            t2 = threading.Thread(target=run2)
            t2.start()
            t1.join(timeout=10.0)
            t2.join(timeout=10.0)

        self.assertEqual(errors, [])
        self.assertEqual(max_active, 1)
        self.assertEqual(sorted(r.apart for r in self.ch._final_rows()), [1, 1])
        c1 = hub_clickhouse.ClickHouseClient("http://127.0.0.1:18123")
        c2 = hub_clickhouse.ClickHouseClient("http://127.0.0.1:18123")
        self.addCleanup(c1.close)
        self.addCleanup(c2.close)
        self.assertEqual(
            hub_hybrid._backend_pair_key(self.root / "meta.db", c1),
            hub_hybrid._backend_pair_key(self.root / "meta.db", c2),
        )

    def test_sqlite_valid_large_generation_and_revision_versions(self):
        uid = "x:00000000-0000-4000-8000-000000000601"
        r1, d1 = _make_batch(
            self.enrollment,
            self.machine,
            [call(uid, out=5)],
            start_seq=1,
            gen=2**24,
            revisions=[2**40],
        )
        self.store.accept_batch(
            r1, d1, enrollment=self.enrollment, machine=self.machine, generation=2**24
        )
        max_val = 2**63 - 1
        r2, d2 = _make_batch(
            self.enrollment,
            self.machine,
            [call(uid, out=42)],
            start_seq=1,
            gen=max_val,
            revisions=[max_val],
        )
        self.store.accept_batch(
            r2, d2, enrollment=self.enrollment, machine=self.machine, generation=max_val
        )
        live = self.ch._final_rows()
        self.assertEqual(len(live), 1)
        self.assertEqual(
            (live[0].generation, live[0].revision, live[0].out), (max_val, max_val, 42)
        )

        # Lower revision at same max generation must not overwrite.
        r3, d3 = _make_batch(
            self.enrollment,
            self.machine,
            [call(uid, out=99)],
            start_seq=2,
            gen=max_val,
            revisions=[max_val - 1],
        )
        self.store.accept_batch(
            r3, d3, enrollment=self.enrollment, machine=self.machine, generation=max_val
        )
        live = self.ch._final_rows()
        self.assertEqual(
            (live[0].generation, live[0].revision, live[0].out), (max_val, max_val, 42)
        )

    def test_old_session_kept_in_review_refresh_across_replay(self):
        parent = "00000000-0000-4000-8000-000000000701"
        other_sess = "00000000-0000-4000-8000-000000000702"
        child = "00000000-0000-4000-8000-000000000703"
        blocker_uid = "x:00000000-0000-4000-8000-000000000704"
        rev_uid = "x:00000000-0000-4000-8000-000000000705"
        card = _review_card()

        r1, d1 = _make_batch(
            self.enrollment,
            self.machine,
            [
                _session_event("codex", child, parent_session=parent),
                dict(
                    call("x:00000000-0000-4000-8000-000000000706", out=1),
                    session=parent,
                    model="gpt-5.5",
                ),
                dict(call(blocker_uid, out=1), session=parent, model="other"),
                dict(call(rev_uid, out=10), session=child, model="codex-auto-review", fresh_in=0),
            ],
            start_seq=1,
            revisions=[1, 1, 1, 1],
        )
        self.store.accept_batch(
            r1, d1, enrollment=self.enrollment, machine=self.machine, generation=1, card=card
        )
        with self.store.meta.readonly() as db:
            self.assertEqual(db.execute("SELECT count(*) FROM review_prices").fetchone()[0], 0)

        # Move the unpriced blocker out of parent into other_sess, crash at record_receipt, replay.
        r2, d2 = _make_batch(
            self.enrollment,
            self.machine,
            [dict(call(blocker_uid, out=1), session=other_sess, model="other")],
            start_seq=5,
            revisions=[2],
        )
        with patch.object(self.store.meta, "record_receipt", side_effect=RuntimeError("crash")):
            with self.assertRaises(RuntimeError):
                self.store.accept_batch(
                    r2,
                    d2,
                    enrollment=self.enrollment,
                    machine=self.machine,
                    generation=1,
                    card=card,
                )
        self.store.accept_batch(
            r2, d2, enrollment=self.enrollment, machine=self.machine, generation=1, card=card
        )
        with self.store.meta.readonly() as db:
            saved = db.execute("SELECT low,high FROM review_prices").fetchall()
        self.assertEqual(saved, [("20", "20")])

    def test_bounded_pending_decompression_rejects_oversized_stream_without_full_allocation(self):
        bomb = b"\x01" + zlib.compress(b"\x00" * (24 * 1024 * 1024), level=9)
        self.assertLess(len(bomb), 100 * 1024)
        tracemalloc.start()
        try:
            with self.assertRaises(ValueError):
                hub_hybrid._unpack_pending_raw(bomb)
            _current, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        self.assertLess(peak, 8 * 1024 * 1024)

    def test_failing_pending_batch_isolates_computer_and_operator_discard_restores_shared_keys(
        self,
    ):
        s1 = "00000000-0000-4000-8000-000000000801"
        s2 = "00000000-0000-4000-8000-000000000802"
        s3 = "00000000-0000-4000-8000-000000000803"
        k_existing_uid = "x:00000000-0000-4000-8000-000000000811"
        k_new_uid = "x:00000000-0000-4000-8000-000000000812"
        k_existing = hub_hybrid._call_key("codex", k_existing_uid)
        k_new = hub_hybrid._call_key("codex", k_new_uid)
        enroll_b, mach_b = hub_fields.new_machine_id(), hub_fields.new_machine_id()

        # Initial committed state: A has k_existing in S1 (out=10); B has k_existing and k_new in S1.
        ra1, da1 = _make_batch(
            self.enrollment,
            self.machine,
            [dict(call(k_existing_uid, out=10), session=s1)],
            start_seq=1,
            revisions=[1],
        )
        self.store.accept_batch(
            ra1, da1, enrollment=self.enrollment, machine=self.machine, generation=1
        )
        rb1, db1 = _make_batch(
            enroll_b,
            mach_b,
            [
                dict(call(k_existing_uid, out=5), session=s1),
                dict(call(k_new_uid, out=5), session=s1),
            ],
            start_seq=1,
            revisions=[1, 1],
        )
        self.store.accept_batch(rb1, db1, enrollment=enroll_b, machine=mach_b, generation=1)
        self.assertEqual([r.apart for r in self.ch._final_rows()], [0, 0, 0])

        # A moves k_existing to S2 (out=99) and adds k_new in S2 (out=77), crashing at record_receipt.
        ra2, da2 = _make_batch(
            self.enrollment,
            self.machine,
            [
                dict(call(k_existing_uid, out=99), session=s2),
                dict(call(k_new_uid, out=77), session=s2),
            ],
            start_seq=2,
            revisions=[2, 2],
        )
        with patch.object(self.store.meta, "record_receipt", side_effect=RuntimeError("crash")):
            with self.assertRaises(RuntimeError):
                self.store.accept_batch(
                    ra2, da2, enrollment=self.enrollment, machine=self.machine, generation=1
                )

        # Corrupt A's pending payload so recovery permanently fails on A.
        with self.store.meta.write() as db:
            db.execute("UPDATE pending_batches SET payload=?", (b"\x01\xff\xff",))

        # Startup does not abort and reports degraded health with failed pending count.
        restarted = hub_hybrid.HybridStore(self.root / "meta.db", self.ch)
        restarted.initialize()
        self.addCleanup(restarted.close)
        health = restarted.health()
        self.assertEqual(health["status"], "degraded")
        self.assertEqual(health["pending_batches"], 1)
        self.assertEqual(health["failed_pending_batches"], 1)

        # Computer B is completely unblocked and updates k_existing to S3 (out=50).
        rb2, db2 = _make_batch(
            enroll_b,
            mach_b,
            [dict(call(k_existing_uid, out=50), session=s3)],
            start_seq=3,
            revisions=[2],
        )
        restarted.accept_batch(rb2, db2, enrollment=enroll_b, machine=mach_b, generation=1)
        self.assertEqual(restarted.delivery_status(mach_b, 1), 3)

        # Computer A remains blocked until operator discards its broken pending batch.
        ra_next, da_next = _make_batch(
            self.enrollment,
            self.machine,
            [dict(call("x:00000000-0000-4000-8000-000000000813", out=3), session=s1)],
            start_seq=2,
        )
        with self.assertRaises(HubError) as blocked_a:
            restarted.accept_batch(
                ra_next, da_next, enrollment=self.enrollment, machine=self.machine, generation=1
            )
        self.assertEqual((blocked_a.exception.status, blocked_a.exception.code), (409, "conflict"))

        # Operator discards A's pending batch: rolls back A cleanly while preserving B's S3 commit.
        self.assertTrue(restarted.discard_pending_batch(self.machine))
        self.assertFalse(restarted.discard_pending_batch(self.machine))
        self.assertEqual(restarted.health()["status"], "ok")
        self.assertEqual(restarted.health()["pending_batches"], 0)

        live = self.ch._final_rows()
        by_key = {}
        for row in live:
            by_key.setdefault(row.call_key, []).append(row)
        self.assertEqual(len(by_key[k_new]), 1)
        self.assertEqual((by_key[k_new][0].out, by_key[k_new][0].apart), (5, 0))
        self.assertEqual(sorted((r.out, r.apart) for r in by_key[k_existing]), [(10, 1), (50, 1)])

        # Computer A accepts subsequent batches normally again.
        self.assertEqual(
            restarted.accept_batch(
                ra_next, da_next, enrollment=self.enrollment, machine=self.machine, generation=1
            )["materialized_through"],
            2,
        )
        self.assertEqual(restarted.delivery_status(self.machine, 1), 2)
        _ = TS

    def test_ambiguous_timeout_discard_waits_for_query_settlement_and_fences_late_writes(self):
        s1 = "00000000-0000-4000-8000-000000000901"
        s2 = "00000000-0000-4000-8000-000000000902"
        jan_ts, feb_ts = 1769903900, 1769904100
        uid_move = "x:00000000-0000-4000-8000-000000000911"
        uid_new = "x:00000000-0000-4000-8000-000000000912"
        uid_shared = "x:00000000-0000-4000-8000-000000000913"
        k_move = hub_hybrid._call_key("codex", uid_move)
        k_new = hub_hybrid._call_key("codex", uid_new)
        k_shared = hub_hybrid._call_key("codex", uid_shared)
        enroll_b, mach_b = hub_fields.new_machine_id(), hub_fields.new_machine_id()

        ra1, da1 = _make_batch(
            self.enrollment,
            self.machine,
            [dict(call(uid_move, out=10), session=s1, ts=jan_ts)],
            start_seq=1,
            revisions=[1],
        )
        self.store.accept_batch(
            ra1, da1, enrollment=self.enrollment, machine=self.machine, generation=1
        )
        rb1, db1 = _make_batch(
            enroll_b,
            mach_b,
            [dict(call(uid_shared, out=5), session=s1, ts=jan_ts)],
            start_seq=1,
            revisions=[1],
        )
        self.store.accept_batch(rb1, db1, enrollment=enroll_b, machine=mach_b, generation=1)

        # Ambiguous timeout: insert_calls receives a persisted query_id, times out before writing.
        ra2, da2 = _make_batch(
            self.enrollment,
            self.machine,
            [
                dict(call(uid_move, out=99), session=s2, ts=feb_ts),
                dict(call(uid_new, out=77), session=s2, ts=jan_ts),
                dict(call(uid_shared, out=88), session=s2, ts=jan_ts),
            ],
            start_seq=2,
            revisions=[2, 1, 1],
        )
        in_flight = []

        def timed_out_insert(rows, *, async_insert=True, query_id=None):
            in_flight.append((list(rows), query_id))
            raise HubError(503, "unavailable")

        with patch.object(self.ch, "insert_calls", side_effect=timed_out_insert):
            with self.assertRaises(HubError):
                self.store.accept_batch(
                    ra2, da2, enrollment=self.enrollment, machine=self.machine, generation=1
                )
        self.assertEqual(len(in_flight), 1)
        in_flight_rows, qid = in_flight[0]
        self.assertTrue(qid)

        # Discard refuses while ClickHouse settlement check is unavailable or query is still running.
        self.ch.fail_settle = True
        with self.assertRaises(HubError) as settle_down:
            self.store.discard_pending_batch(self.machine)
        self.assertEqual(settle_down.exception.status, 503)
        self.assertIn("confirm", settle_down.exception.reason)

        self.ch.fail_settle = False
        self.ch.unkillable_queries = {qid}
        with self.assertRaises(HubError) as still_running:
            self.store.discard_pending_batch(self.machine)
        self.assertEqual(still_running.exception.status, 503)
        self.assertIn(qid, still_running.exception.reason)
        with self.store.meta.readonly() as db:
            self.assertEqual(db.execute("SELECT count(*) FROM pending_batches").fetchone()[0], 1)

        # Once confirmed finished/killed (even with unchanged snapshot), discard fences all targets.
        self.ch.unkillable_queries.clear()
        self.assertTrue(self.store.discard_pending_batch(self.machine))
        self.assertIn([qid], self.ch.settled_calls)

        # Simulate the timed-out insert landing late in ClickHouse after discard cleared pending.
        self.ch.rows.extend(in_flight_rows)
        by_key = {}
        for row in self.ch._final_rows():
            by_key.setdefault(row.call_key, []).append(row)
        self.assertNotIn(k_new, by_key)
        self.assertEqual([(r.out, r.ts, r.apart) for r in by_key[k_move]], [(10, jan_ts, 0)])
        self.assertEqual([(r.out, r.ts, r.apart) for r in by_key[k_shared]], [(5, jan_ts, 0)])

    def test_malformed_touched_sessions_isolated_and_pending_rows_loaded_lazily(self):
        uid1 = "x:00000000-0000-4000-8000-000000000921"
        uid2 = "x:00000000-0000-4000-8000-000000000922"
        uid3 = "x:00000000-0000-4000-8000-000000000923"
        enroll_b, mach_b = hub_fields.new_machine_id(), hub_fields.new_machine_id()

        r1, d1 = _make_batch(self.enrollment, self.machine, [call(uid1, out=10)], start_seq=1)
        self.store.accept_batch(
            r1, d1, enrollment=self.enrollment, machine=self.machine, generation=1
        )
        ra2, da2 = _make_batch(
            self.enrollment,
            self.machine,
            [call(uid1, out=99), call(uid2, out=77)],
            start_seq=2,
            revisions=[2, 1],
        )
        with patch.object(self.store.meta, "record_receipt", side_effect=RuntimeError("crash")):
            with self.assertRaises(RuntimeError):
                self.store.accept_batch(
                    ra2, da2, enrollment=self.enrollment, machine=self.machine, generation=1
                )
        rb1, db1 = _make_batch(enroll_b, mach_b, [call(uid3, out=5)], start_seq=1)
        with patch.object(self.store.meta, "record_receipt", side_effect=RuntimeError("crash")):
            with self.assertRaises(RuntimeError):
                self.store.accept_batch(rb1, db1, enrollment=enroll_b, machine=mach_b, generation=1)

        with self.store.meta.write() as db:
            cid_a = db.execute(
                "SELECT id FROM computers WHERE machine=?", (self.machine,)
            ).fetchone()[0]
            cid_b = db.execute("SELECT id FROM computers WHERE machine=?", (mach_b,)).fetchone()[0]
            db.execute(
                "UPDATE pending_batches SET touched_sessions=? WHERE computer=?",
                ("{bad", cid_a),
            )

        restarted = hub_hybrid.HybridStore(self.root / "meta.db", self.ch)
        self.addCleanup(restarted.close)
        seen_reads = []
        orig_pending_batch = restarted.meta.pending_batch

        def tracked_pending_batch(db, computer):
            seen_reads.append(computer)
            return orig_pending_batch(db, computer)

        with patch.object(restarted.meta, "pending_batch", side_effect=tracked_pending_batch):
            restarted.initialize()
            self.assertEqual(seen_reads, [cid_a, cid_b])
            self.assertEqual(restarted.delivery_status(mach_b, 1), 1)

            seen_reads.clear()
            self.assertEqual(
                restarted.health(),
                {
                    "status": "degraded",
                    "backend": "clickhouse-hybrid",
                    "store": "hybrid",
                    "clickhouse": {"reachable": True, "active_parts": None},
                    "pending_batches": 1,
                    "failed_pending_batches": 1,
                },
            )
            self.assertEqual(seen_reads, [])

            ra3, da3 = _make_batch(
                self.enrollment,
                self.machine,
                [call("x:00000000-0000-4000-8000-000000000924", out=3)],
                start_seq=2,
            )
            with self.assertRaises(HubError) as blocked:
                restarted.accept_batch(
                    ra3, da3, enrollment=self.enrollment, machine=self.machine, generation=1
                )
            self.assertEqual((blocked.exception.status, blocked.exception.code), (409, "conflict"))

        self.assertTrue(restarted.discard_pending_batch(self.machine))
        self.assertEqual(restarted.health()["status"], "ok")
        k1, k3 = hub_hybrid._call_key("codex", uid1), hub_hybrid._call_key("codex", uid3)
        by_key = {r.call_key: r.out for r in self.ch._final_rows()}
        self.assertEqual(by_key, {k1: 10, k3: 5})
