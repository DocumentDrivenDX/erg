"""The closing walk must close exactly what the whole-ledger scan would.

``hub_store._groups`` stays in the source only as this oracle: every randomized
ledger below is built once through the normal ingest paths, then
``_closing_groups`` is compared against ``_groups`` filtered by the same readiness
rule ``close_expired`` applies. Links, parents, shared call keys, sessions that have
not arrived, open jobs, recent jobs and mixed call ages all appear, because any of
them can hold a group shut that the walk must leave shut.
"""

import json
import os
import random
import re
import tempfile
import unittest
import uuid
from collections import defaultdict
from pathlib import Path
from unittest.mock import patch

from test_hub_scorecard import FIXTURE, ScorecardClickHouse
from test_hub_store import SESSION, TS, accept, batch, call, job, setup_hub, wire_machine

from erg import delivery_protocol, hub_fields, hub_hybrid, hub_meta, hub_store
from erg.hub_fields import HubError

DAY = 86400
RETENTION = hub_store.RETENTION_SECONDS
OLD = TS - 30 * DAY


def name(seed, index):
    return str(uuid.UUID(int=(seed << 40) | index))


def age(rng, cutoff):
    """Call ages straddle the cutoff, including both boundary seconds."""
    choice = rng.random()
    if choice < 0.55:
        return OLD - rng.randint(1, 20 * DAY)
    if choice < 0.7:
        return cutoff - 1
    if choice < 0.85:
        return cutoff
    return cutoff + rng.randint(1, DAY)


class GroupWalkEquivalence(unittest.TestCase):
    def compare(self, seed):
        rng = random.Random(seed)
        setup_hub(self)
        db = self.db
        cutoff = TS + RETENTION
        names = [name(seed, index) for index in range(rng.randint(3, 7))]
        ghosts = [name(seed, 90 + index) for index in range(rng.randint(0, 2))]
        events = []
        remote = []
        shared_pool = []
        for index, session in enumerate(names):
            parent = names[rng.randrange(index)] if index and rng.random() < 0.4 else None
            event = dict(
                t="session",
                uid=f"codex:{session}",
                ts=OLD,
                tool="codex",
                session=session,
            )
            if parent:
                event["parent_session"] = parent
            events.append(event)
            for number in range(rng.randint(0, 3)):
                uid = f"x:{seed}:{index}:{number}"
                events.append(
                    dict(call(uid=uid, out=rng.randint(1, 9)), session=session, ts=age(rng, cutoff))
                )
                shared_pool.append((uid, session))
        # Shared call keys join sessions. A key cannot repeat on one computer,
        # so every copy lands on machine B, and no key is copied there twice.
        copied = set()
        for _ in range(rng.randint(0, 3) if shared_pool else 0):
            uid, origin = rng.choice(shared_pool)
            target = rng.choice([item for item in names if item != origin])
            if uid in copied:
                continue
            copied.add(uid)
            remote.append(
                dict(call(uid=uid, out=rng.randint(1, 9)), session=target, ts=age(rng, cutoff))
            )
        jobs = []
        for number in range(rng.randint(1, 5)):
            picks = rng.sample(names + ghosts, k=rng.randint(1, 2))
            outcome = rng.choice(["finished", "failed", "cancelled", "open", "open"])
            finished = (
                None
                if outcome == "open"
                else rng.choice([cutoff - 1, cutoff, cutoff + rng.randint(1, DAY)])
            )
            jobs.append(
                job(
                    f"w{seed}_{number}",
                    sessions=[dict(tool="codex", session=item) for item in picks],
                    outcome=outcome,
                    finished_at=finished,
                )
            )
        accept(db, batch(events))
        if remote:
            accept(db, batch(remote, machine="B"), machine="B")
        hub_store.accept_work(db, jobs)

        all_groups = sorted(hub_store._groups(db))
        expected = sorted(
            group for group in all_groups if hub_store._ready(db, group[0], group[1], cutoff)
        )
        # close_expired confirms every candidate with the same readiness rule, so
        # the comparison applies it to the walk too; only ready groups must agree.
        walked = sorted(
            group
            for group in hub_store._closing_groups(db, cutoff)
            if hub_store._ready(db, group[0], group[1], cutoff)
        )
        self.assertEqual(walked, expected, f"seed {seed}: walk disagrees with the oracle")
        for group in hub_store._closing_groups(db, cutoff):
            self.assertIn(group, all_groups)

    def test_walk_matches_the_full_scan_on_randomized_ledgers(self):
        for seed in range(30):
            with self.subTest(seed=seed):
                self.compare(seed)

    def test_a_group_joined_only_through_a_new_call(self):
        setup_hub(self)
        db = self.db
        cutoff = TS + RETENTION
        first, second, third = name(7, 1), name(7, 2), name(7, 3)
        numbers = {}
        accept(
            db,
            batch(
                [
                    dict(call("x:key"), session=first, ts=OLD),
                    dict(call("y:key"), session=second, ts=OLD),
                    dict(call("z:key"), session=third, ts=OLD),
                ]
            ),
        )
        hub_store.accept_work(
            db,
            [
                job("jx", sessions=[dict(tool="codex", session=first)], finished_at=cutoff - 1),
                job("jy", sessions=[dict(tool="codex", session=second)], finished_at=cutoff - 1),
            ],
        )
        for session in (first, second, third):
            numbers[session] = db.execute(
                "SELECT id FROM sessions WHERE session=?", (session,)
            ).fetchone()[0]

        def oracle():
            return sorted(
                group
                for group in hub_store._groups(db)
                if hub_store._ready(db, group[0], group[1], cutoff)
            )

        def walked():
            return sorted(
                group
                for group in hub_store._closing_groups(db, cutoff)
                if hub_store._ready(db, group[0], group[1], cutoff)
            )

        before = walked()
        self.assertEqual(before, oracle())
        self.assertEqual(len(before), 3)

        # A brand new call reusing x's key from another computer joins the two.
        # Sharing always crosses computers: the key cannot repeat on one computer.
        accept(
            db,
            batch([dict(call("x:key", out=5), session=third, ts=OLD)], machine="B"),
            machine="B",
        )
        joined = walked()
        self.assertEqual(joined, oracle())
        self.assertEqual(len(joined), 2)
        pair = [group for group in joined if set(group[1]) == {numbers[first], numbers[third]}]
        self.assertEqual(len(pair), 1)
        self.assertEqual(pair[0][0], (hub_fields.opaque_id("jx"),))

        # The same trick with a call newer than the cutoff holds the merged group shut.
        accept(
            db,
            batch(
                [dict(call("y:key", out=6), session=first, ts=cutoff)],
                machine="B",
                first=2,
                revision=2,
            ),
            machine="B",
        )
        held = walked()
        self.assertEqual(held, oracle())
        self.assertEqual(held, [])


OTHER = "00000000-0000-4000-8000-000000000002"
ALONE = "00000000-0000-4000-8000-000000000003"
NOW = TS + 10 + RETENTION + 1


class ClosingClickHouse(ScorecardClickHouse):
    """FINAL fake that also answers the closing scan and applies its deletes."""

    def __init__(self):
        super().__init__()
        self.fail_delete = False

    def query_tsv(self, sql, *, params=None):
        final = self._final_rows()
        if "/*erg-expired*/" in sql:
            cutoff = _sql_int(sql, r"ts < (-?\d+)")
            sessions = sorted({row.session for row in final if row.ts < cutoff})
            return [[str(session)] for session in sessions]
        if "/*erg-shared*/" in sql:
            session = _sql_int(sql, r"session = (-?\d+)")
            keys = {row.call_key for row in final if row.session == session}
            others = sorted(
                {row.session for row in final if row.call_key in keys and row.session != session}
            )
            return [[str(other)] for other in others]
        if "/*erg-recent*/" in sql:
            session = _sql_int(sql, r"session = (-?\d+)")
            cutoff = _sql_int(sql, r"ts >= (-?\d+)")
            if any(row.session == session and row.ts >= cutoff for row in final):
                return [["1"]]
            return []
        if "/*erg-any*/" in sql:
            wanted = _sql_ints(sql)
            if any(row.session in wanted for row in final):
                return [["1"]]
            return []
        if "/*erg-computers*/" in sql:
            session = _sql_int(sql, r"session = (-?\d+)")
            computers = sorted({row.computer for row in final if row.session == session})
            return [[str(computer)] for computer in computers]
        if "/*erg-keys*/" in sql:
            wanted = _sql_ints(sql)
            keys = sorted({row.call_key.hex() for row in final if row.session in wanted})
            return [[key] for key in keys]
        if "/*erg-max-ts*/" in sql:
            now = _sql_int(sql, r"ts <= (-?\d+)")
            found = [row.ts for row in final if row.ts <= now]
            return [["\\N"]] if not found else [[str(max(found))]]
        if "/*erg-bounds*/" in sql:
            wanted = _sql_ints(sql)
            rows = [row for row in final if row.session in wanted]
            if not rows:
                return [["0", "\\N"]]
            return [[str(len(rows)), str(min(row.ts for row in rows))]]
        if "/*erg-newest*/" in sql:
            wanted = _sql_ints(sql)
            cutoff = _sql_int(sql, r"ts >= (-?\d+)")
            return [
                [str(row.ts), str(row.session), row.call_key.hex()]
                for row in final
                if row.session in wanted and row.ts >= cutoff
            ]
        if "/*erg-pairs*/" in sql:
            rows = sorted(final, key=lambda row: (row.call_key, row.session))
            return [[row.call_key.hex(), str(row.session)] for row in rows]
        return super().query_tsv(sql, params=params)

    def command(self, sql):
        if not sql.startswith("DELETE FROM ") or "mutations_sync = 1" not in sql:
            raise AssertionError(sql)
        if "session IN" in sql:
            if self.fail_delete:
                self.fail_delete = False
                raise HubError(503, "unavailable")
            gone = _sql_ints(sql)
            self.rows = [row for row in self.rows if row.session not in gone]
            return
        if "call_key IN" in sql:
            keys = {bytes.fromhex(item) for item in re_hexes(sql)}
            self.rows = [row for row in self.rows if row.call_key not in keys]
            return
        raise AssertionError(sql)


def _sql_int(sql, pattern):
    return int(re.search(pattern, sql).group(1))


def _sql_ints(sql):
    body = re.search(r"session IN \(([^)]*)\)", sql).group(1)
    return {int(part) for part in body.split(",") if part.strip()}


def re_hexes(sql):
    return re.findall(r"unhex\('([0-9a-fA-F]+)'\)", sql)


def open_closing(test):
    scratch = tempfile.TemporaryDirectory()
    test.addCleanup(scratch.cleanup)
    disk = patch.object(hub_meta.shutil, "disk_usage")
    disk.start().return_value.free = hub_meta.MIN_FREE_BYTES
    test.addCleanup(disk.stop)
    path = Path(scratch.name) / "meta.db"
    store = hub_hybrid.HybridStore(path, ClosingClickHouse())
    store.initialize()
    test.addCleanup(store.close)
    return store, path


def accept_hybrid(store, raw, machine="A", generation=1):
    remote = wire_machine(machine)
    return store.accept_batch(
        raw,
        delivery_protocol.digest(raw),
        enrollment=remote,
        machine=remote,
        generation=generation,
    )


def live_sessions(store):
    return {row.session for row in store.ch._final_rows()}


class HybridClosingTest(unittest.TestCase):
    def test_unconnected_groups_close_without_taking_a_held_group(self):
        store, _path = open_closing(self)
        accept_hybrid(store, batch([call()]))
        accept_hybrid(
            store, batch([dict(call("x:resp_2"), session=OTHER)], machine="B"), machine="B"
        )
        accept_hybrid(
            store,
            batch([dict(call("x:resp_3"), session=ALONE)], first=2, revision=2),
        )
        store.accept_work(
            [
                job(),
                job("other", sessions=[dict(tool="codex", session=OTHER)]),
                job(
                    "open",
                    outcome="open",
                    finished_at=None,
                    sessions=[dict(tool="codex", session=ALONE)],
                ),
            ]
        )
        self.assertEqual(store.close_expired(NOW), 2)
        with store.meta.readonly() as db:
            kept = db.execute(
                "SELECT session FROM sessions WHERE id=?", (next(iter(live_sessions(store))),)
            ).fetchone()[0]
            closed = {row[0] for row in db.execute("SELECT key FROM closed_calls")}
        self.assertEqual(kept, ALONE)
        self.assertEqual(len(closed), 2)
        self.assertEqual(store.close_expired(NOW), 0)

    def test_a_shared_key_or_a_parent_holds_the_whole_group(self):
        for link in ("shared call", "parent"):
            with self.subTest(link=link):
                store, _path = open_closing(self)
                if link == "shared call":
                    accept_hybrid(store, batch([call(), dict(call("x:resp_2"), session=ALONE)]))
                    accept_hybrid(
                        store,
                        batch([dict(call(), session=OTHER)], machine="B"),
                        machine="B",
                    )
                else:
                    child = dict(
                        t="session",
                        uid=f"codex:{OTHER}",
                        ts=TS,
                        tool="codex",
                        session=OTHER,
                        parent_session=SESSION,
                    )
                    accept_hybrid(
                        store, batch([call(), child, dict(call("x:resp_2"), session=ALONE)])
                    )
                store.accept_work(
                    [
                        job(),
                        job(
                            "open",
                            outcome="open",
                            finished_at=None,
                            sessions=[dict(tool="codex", session=OTHER)],
                        ),
                        job("alone", sessions=[dict(tool="codex", session=ALONE)]),
                    ]
                )
                self.assertEqual(store.close_expired(NOW), 1)
                with store.meta.readonly() as db:
                    kept = {
                        row[0]
                        for row in db.execute(
                            "SELECT session FROM sessions WHERE id IN ({})".format(
                                ",".join("?" * len(live_sessions(store)))
                            ),
                            tuple(live_sessions(store)),
                        )
                    }
                self.assertEqual(kept, {SESSION} if link == "parent" else {SESSION, OTHER})
                held = store.status(NOW)["held_groups"]
                self.assertEqual(len(held), 1)
                self.assertEqual(held[0]["held_by"]["reason"], "open_job")

    def test_a_recent_call_holds_its_group_open(self):
        store, _path = open_closing(self)
        accept_hybrid(store, batch([dict(call(), ts=NOW - RETENTION)]))
        store.accept_work([job()])
        self.assertEqual(store.close_expired(NOW), 0)
        self.assertEqual(len(store.ch._final_rows()), 1)

    def test_a_closed_call_does_not_return_and_counts_as_late(self):
        store, _path = open_closing(self)
        accept_hybrid(store, batch([call()]))
        store.accept_work([job()])
        before = store.scorecard(TS, TS + 1)
        self.assertEqual(store.close_expired(NOW), 1)
        self.assertEqual(store.ch._final_rows(), [])
        self.assertEqual(store.scorecard(TS, TS + 1), before)
        accept_hybrid(store, batch([call()], first=2, revision=2))
        self.assertEqual(store.ch._final_rows(), [])
        self.assertEqual(store.scorecard(TS, TS + 1), before)
        with store.meta.readonly() as db:
            late = db.execute("SELECT calls FROM late_calls WHERE id=1").fetchone()
        self.assertEqual(late[0], 1)

    def test_a_crash_after_the_meta_commit_is_healed_by_the_sweep(self):
        store, _path = open_closing(self)
        accept_hybrid(store, batch([call()]))
        store.accept_work([job()])
        before = store.scorecard(TS, TS + 1)
        store.ch.fail_delete = True
        with self.assertRaises(HubError):
            store.close_expired(NOW)
        self.assertEqual(len(store.ch._final_rows()), 1)
        with store.meta.readonly() as db:
            self.assertIsNotNone(db.execute("SELECT 1 FROM closed_jobs").fetchone())
        self.assertEqual(store.close_expired(NOW), 0)
        self.assertEqual(store.ch._final_rows(), [])
        self.assertEqual(store.scorecard(TS, TS + 1), before)

    def test_startup_sweep_removes_a_call_whose_key_is_already_closed(self):
        store, _path = open_closing(self)
        accept_hybrid(store, batch([call()]))
        store.accept_work([job()])
        kept = store.ch._final_rows()[0]
        self.assertEqual(store.close_expired(NOW), 1)
        store.ch.rows.append(kept)
        self.assertEqual(len(store.ch._final_rows()), 1)
        store.initialize()
        self.assertEqual(store.ch._final_rows(), [])

    def test_a_pending_computer_holds_only_the_group_it_touches(self):
        store, _path = open_closing(self)
        accept_hybrid(store, batch([call()]))
        accept_hybrid(
            store, batch([dict(call("x:resp_2"), session=OTHER)], machine="B"), machine="B"
        )
        store.accept_work([job(), job("other", sessions=[dict(tool="codex", session=OTHER)])])
        with store.meta.write() as db:
            computer = db.execute(
                "SELECT id FROM computers WHERE machine=?", (wire_machine("A"),)
            ).fetchone()[0]
            session = db.execute("SELECT id FROM sessions WHERE session=?", (SESSION,)).fetchone()[
                0
            ]
            db.execute(
                "INSERT INTO pending_batches VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    computer,
                    "enrollment",
                    1,
                    b"\x00" * 16,
                    b"\x11" * 32,
                    1,
                    1,
                    json.dumps([session]),
                    b"",
                    b"",
                    "[]",
                    b"",
                    None,
                ),
            )
        self.assertEqual(store.close_expired(NOW), 1)
        self.assertEqual(len(store.ch._final_rows()), 1)
        with store.meta.write() as db:
            db.execute("DELETE FROM pending_batches")
        self.assertEqual(store.close_expired(NOW), 1)
        self.assertEqual(store.ch._final_rows(), [])

    def test_daily_closing_keeps_a_recent_call_and_records_the_run(self):
        store, _path = open_closing(self)
        accept_hybrid(store, batch([call(), dict(call("x:resp_2"), session=OTHER, ts=NOW)]))
        store.accept_work(
            [
                job(),
                job(
                    "recent",
                    sessions=[dict(tool="codex", session=OTHER)],
                    finished_at=NOW,
                ),
            ]
        )
        result = store.run_daily_closing(
            now=NOW, monotonic=10.0, start_wall=NOW - 10.0, start_monotonic=0.0
        )
        self.assertEqual(result, dict(ran=True, closed=1, skip_reason=None))
        self.assertEqual(len(store.ch._final_rows()), 1)
        self.assertEqual(store.status(NOW)["closing"]["last_run_at"], NOW)

    def test_fixture_check_5_survives_deletion(self):
        store, path = open_closing(self)
        fixture = json.loads(FIXTURE.read_text())
        public = hub_fields.public_models() | {"fixture-a", "fixture-b", "fixture-unpriced"}
        models = patch.object(hub_fields, "public_models", return_value=public)
        models.start()
        self.addCleanup(models.stop)
        ledger = path.with_name("prices.json")
        ledger.write_text(json.dumps(fixture["price_card"]))
        env = patch.dict(os.environ, ERG_PRICE_LEDGER=str(ledger))
        env.start()
        self.addCleanup(env.stop)
        events = defaultdict(list)
        for machine, tool, session, kind, parent in fixture["sessions"]:
            events[machine].append(
                dict(
                    t="session",
                    uid=f"{tool}:{session}",
                    ts=TS,
                    last_ts=TS,
                    tool=tool,
                    session=session,
                    kind=kind,
                    parent_session=parent,
                    usage_status="observed",
                )
            )
        fields = (
            "tool",
            "uid",
            "ts",
            "session",
            "model",
            "fresh_in",
            "cache_read",
            "cache_write",
            "out",
            "cache_write_5m",
            "cache_write_1h",
        )
        for machine, *values in fixture["calls"]:
            events[machine].append(dict(zip(fields, values), t="llm", kind="main", reasoning=0))
        for machine, rows in events.items():
            accept_hybrid(store, batch(rows, machine=machine), machine=machine)
        work = [
            dict(record, job_id=hub_fields.opaque_id(record["job_id"]))
            for record in fixture["work"]
        ]
        store.accept_work(work)
        for expected in fixture["expected"]:
            self.assertEqual(store.scorecard(expected["from"], expected["to"]), expected)
        self.assertGreater(store.close_expired(1804809600), 0)
        for expected in fixture["expected"]:
            self.assertEqual(store.scorecard(expected["from"], expected["to"]), expected)
        self.assertEqual(store.ch._final_rows(), [])


if __name__ == "__main__":
    unittest.main()
