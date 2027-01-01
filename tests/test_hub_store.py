import concurrent.futures
import io
import select
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
import uuid
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from erg import delivery_protocol, hub_fields, hub_scorecard, hub_store, store, unified

SESSION = "00000000-0000-4000-8000-000000000001"
TS = 1796083200
MACHINE = "A"
TABLES = ("computers", "receipts", "sessions", "calls", "session_totals")


def call(uid="x:resp_1", out=10):
    return dict(
        t="llm",
        tool="codex",
        session=SESSION,
        uid=uid,
        ts=TS,
        model="fixture-unpriced",
        kind="main",
        fresh_in=2,
        cache_read=0,
        cache_write=0,
        out=out,
    )


def job(job_id="j1", revision=1, **changes):
    return dict(
        dict(
            type="job",
            job_id=hub_fields.opaque_id(job_id),
            revision=revision,
            agent="codex",
            model="fixture-unpriced",
            started_at=TS,
            finished_at=TS + 10,
            outcome="finished",
            sessions=[dict(tool="codex", session=SESSION)],
        ),
        **changes,
    )


def review(revision=1, **changes):
    if "job_id" in changes:
        changes["job_id"] = hub_fields.opaque_id(changes["job_id"])
    return dict(
        dict(
            type="review",
            job_id=hub_fields.opaque_id("j1"),
            round=1,
            revision=revision,
            verdict="changes",
            reviewed_at=TS + 11,
        ),
        **changes,
    )


def wire_machine(label):
    return str(uuid.UUID(bytes=uuid.uuid5(uuid.NAMESPACE_OID, label).bytes, version=4))


def batch(events, *, machine=MACHINE, generation=1, first=1, revision=1, batch_id=None):
    remote = wire_machine(machine)
    items = []
    for offset, event in enumerate(events):
        values = unified.normalize(machine, event)
        row = dict(zip(("event_id", "machine", "kind", "ts", "payload", "content_hash"), values))
        row["seq"] = revision + offset
        items.extend(
            delivery_protocol.record_items(
                hub_fields.reduce_observation(row, remote), first + offset
            )
        )
    return delivery_protocol.batch(
        dict(enrollment_id=remote, installation_id=remote, destination_generation=str(generation)),
        items,
        batch_id=batch_id,
    )


def accept(db, raw, machine=MACHINE, generation=1):
    return hub_store.accept_batch(
        db,
        raw,
        delivery_protocol.digest(raw),
        enrollment=wire_machine(machine),
        machine=wire_machine(machine),
        generation=generation,
    )


class FaultConnection(sqlite3.Connection):
    after_sql = None

    def execute(self, sql, parameters=()):
        result = super().execute(sql, parameters)
        if self.after_sql and sql.startswith(self.after_sql):
            raise RuntimeError("injected write failure")
        return result

    def executemany(self, sql, parameters):
        result = super().executemany(sql, parameters)
        if self.after_sql and sql.startswith(self.after_sql):
            raise RuntimeError("injected write failure")
        return result


class CrashConnection(sqlite3.Connection):
    stop_after_commit = False

    def commit(self):
        if self.stop_after_commit:
            super().commit()
        print("at commit boundary", flush=True)
        sys.stdin.buffer.read(1)


def setup_hub(test):
    disk = patch.object(hub_store.shutil, "disk_usage")
    disk.start().return_value.free = hub_store.MIN_FREE_BYTES
    test.addCleanup(disk.stop)
    scratch = tempfile.TemporaryDirectory()
    test.addCleanup(scratch.cleanup)
    test.path = Path(scratch.name).resolve() / "hub.db"
    card = test.path.with_name("empty-prices.json")
    card.write_text('{"entries":[]}')
    override = patch.dict("os.environ", ERG_PRICE_LEDGER=str(card))
    override.start()
    test.addCleanup(override.stop)
    hub_store.initialize(test.path)
    test.db = hub_store.connect(test.path)
    test.addCleanup(test.db.close)


class HubStoreTest(unittest.TestCase):
    def setUp(self):
        setup_hub(self)

    def assert_counts(self, db, count):
        for table in TABLES:
            with self.subTest(table=table):
                self.assertEqual(db.execute(f"SELECT count(*) FROM {table}").fetchone()[0], count)

    def test_writes_happen_one_at_a_time(self):
        barrier = threading.Barrier(8, timeout=10)

        def send(number):
            machine = f"fixture-{number}"
            with closing(hub_store.connect(self.path)) as db:
                session = f"00000000-0000-4000-8000-{number:012d}"
                raw = batch(
                    [dict(call(f"x:resp_{number}", out=number), session=session)], machine=machine
                )
                barrier.wait()
                accept(db, raw, machine=machine)
                barrier.wait()
                linked = [dict(tool="codex", session=session)]
                hub_store.accept_work(
                    db,
                    [
                        job(
                            f"j{number}",
                            started_at=TS + number,
                            finished_at=TS + number + 1,
                            sessions=linked,
                        )
                    ],
                )

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(send, range(8)))
        self.assert_counts(self.db, 8)
        (row,) = hub_scorecard.scorecard(self.db, TS, TS + 20)["rows"]
        self.assertEqual((row["jobs"], row["calls"], row["out"]), (8, 8, 28))

    def test_receipt_and_projection_commit_together(self):
        raw = batch([call()])
        with closing(sqlite3.connect(self.path, factory=FaultConnection)) as db:
            for statement in (
                "INSERT INTO computers",
                "INSERT INTO sessions",
                "INSERT INTO models",
                "INSERT INTO calls",
                "INSERT INTO session_totals",
                "INSERT INTO receipts",
            ):
                with self.subTest(statement=statement):
                    db.after_sql = statement
                    with self.assertRaisesRegex(RuntimeError, "injected"):
                        accept(db, raw)
                    self.assert_counts(self.db, 0)
            db.after_sql = None
            accept(db, raw)
            self.assert_counts(self.db, 1)

    def test_crash_before_and_after_commit(self):
        raw = batch([call()])
        command = [
            sys.executable,
            "-c",
            "import sqlite3, sys; from test_hub_store import accept, CrashConnection; "
            "from erg import hub_store; hub_store.MIN_FREE_BYTES = 0; "
            "db = sqlite3.connect(sys.argv[1], factory=CrashConnection); "
            "db.stop_after_commit = sys.argv[2] == 'True'; "
            "accept(db, bytes.fromhex(sys.argv[3]))",
            str(self.path),
        ]
        # Pass only the checkout and test fixture import paths to the child.
        from os import environ, pathsep

        paths = pathsep.join(
            (
                str(Path(__file__).resolve().parent),
                str(Path(store.__file__).resolve().parent.parent),
            )
        )
        for committed in (False, True):
            with self.subTest(committed=committed):
                with subprocess.Popen(
                    [*command, str(committed), raw.hex()],
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    env=dict(environ, PYTHONPATH=paths),
                ) as child:
                    try:
                        ready, _, _ = select.select([child.stdout], [], [], 10)
                        self.assertTrue(ready, "child did not reach the commit boundary")
                        line = child.stdout.readline()
                        self.assertEqual(line, b"at commit boundary\n", child.poll())
                    finally:
                        if child.poll() is None:
                            child.kill()
                        child.communicate(timeout=10)
                self.assert_counts(self.db, int(committed))
        stored = self.db.execute("SELECT first,last,digest FROM receipts").fetchone()
        hub_store.accept_work(self.db, [job()])
        before = hub_scorecard.scorecard(self.db, TS, TS + 1)
        self.assertEqual(before["rows"][0]["out"], 10)
        receipt = accept(self.db, raw)
        self.assertEqual(receipt["accepted_delivery_seqs"], [1])
        self.assertEqual((1, 1, bytes.fromhex(receipt["batch_sha256"])), stored)
        self.assertEqual(hub_scorecard.scorecard(self.db, TS, TS + 1), before)
        self.assert_counts(self.db, 1)

    def test_full_disk_stores_nothing(self):
        raw = batch([call(f"x:resp_{i}") for i in range(500)])
        pages = self.db.execute("PRAGMA page_count").fetchone()[0]
        self.db.execute(f"PRAGMA max_page_count={pages}")
        with self.assertRaises(hub_fields.HubError) as caught:
            accept(self.db, raw)
        self.assertEqual(caught.exception.status, 503)
        self.assert_counts(self.db, 0)
        self.db.execute(f"PRAGMA max_page_count={pages + 1000}")
        accept(self.db, raw)
        self.assertEqual(self.db.execute("SELECT count(*) FROM calls").fetchone()[0], 500)
        self.assertEqual(
            self.db.execute("SELECT delivered_through FROM computers").fetchone()[0], 500
        )

    def test_replay_usage_batch(self):
        hub_store.accept_work(self.db, [job()])
        raw = batch([call()])
        receipt = accept(self.db, raw)
        baseline = hub_scorecard.scorecard(self.db, TS, TS + 1)
        self.assertEqual(baseline["rows"][0]["out"], 10)
        self.assertEqual(accept(self.db, raw), receipt)
        other = batch([call(out=40)], batch_id=receipt["batch_id"])
        with self.assertRaisesRegex(hub_fields.HubError, "conflict"):
            accept(self.db, other)
        self.assert_counts(self.db, 1)
        self.assertEqual(hub_scorecard.scorecard(self.db, TS, TS + 1), baseline)

    def test_replay_jobs_and_reviews(self):
        latest = [review(3, verdict="pass"), job(revision=3)]
        old = [job(), review()]
        self.assertEqual(hub_store.accept_work(self.db, latest)["stored"], 2)
        self.assertEqual(hub_store.accept_work(self.db, latest[::-1])["unchanged"], 2)
        self.assertEqual(hub_store.accept_work(self.db, old)["older"], 2)
        for different in (job(revision=3, outcome="failed"), review(3)):
            with self.assertRaisesRegex(hub_fields.HubError, "conflict"):
                hub_store.accept_work(self.db, [job("rolled-back"), different])
        self.assertEqual(
            self.db.execute("SELECT job_id,revision FROM hub_jobs").fetchall(),
            [(hub_fields.opaque_id("j1"), 3)],
        )
        self.assertEqual(
            self.db.execute("SELECT job_id,revision FROM hub_reviews").fetchall(),
            [(hub_fields.opaque_id("j1"), 3)],
        )

    def test_one_record_identity(self):
        accept(self.db, batch([call()]))
        accept(self.db, batch([call(out=21)], generation=2), generation=2)
        self.assertEqual(self.db.execute("SELECT out FROM calls").fetchall(), [(21,)])
        accept(self.db, batch([call()], machine="B"), machine="B")
        self.assertEqual(self.db.execute("SELECT count(*) FROM calls").fetchone()[0], 2)
        hub_store.accept_work(self.db, [job()])
        (row,) = hub_scorecard.scorecard(self.db, TS, TS + 1)["rows"]
        self.assertEqual((row["calls"], row["out"]), (1, 21))

    def test_older_generation_never_wins(self):
        accept(self.db, batch([call()], generation=2, revision=9), generation=2)
        with self.assertRaisesRegex(hub_fields.HubError, "resync_required"):
            accept(self.db, batch([call(out=99)], revision=12))
        accept(self.db, batch([call(out=22)], generation=2, first=2, revision=8), generation=2)
        self.assertEqual(self.db.execute("SELECT out FROM calls").fetchone()[0], 10)
        self.assertEqual(
            self.db.execute("SELECT generation,revision FROM calls").fetchone(), (2, 9)
        )

    def test_new_revision_can_correct_output_downwards(self):
        accept(self.db, batch([call(out=100)]))
        accept(self.db, batch([call(out=3)], first=2, revision=2))
        self.assertEqual(self.db.execute("SELECT out FROM calls").fetchone()[0], 3)
        self.assertEqual(
            self.db.execute("SELECT calls,out FROM session_totals").fetchall(), [(1, 3)]
        )

    def test_job_and_review_names_are_opaque_before_storage(self):
        name = "person-invented-project"
        with self.assertRaisesRegex(hub_fields.HubError, "bad_request"):
            hub_store.accept_work(self.db, [dict(job(), job_id=name)])
        hub_store.accept_work(self.db, [job(name), review(job_id=name)])
        job_id, encoded = self.db.execute("SELECT job_id,record FROM hub_jobs").fetchone()
        self.assertRegex(job_id, r"^sha256:[0-9a-f]{64}$")
        self.assertNotIn(name, encoded)
        self.assertEqual(self.db.execute("SELECT job_id FROM hub_reviews").fetchone()[0], job_id)

    def test_hostname_does_not_appear_in_batch_or_ledger(self):
        host = "invented-person-laptop"
        raw = batch([call()], machine=host)
        self.assertNotIn(host.encode(), raw)
        accept(self.db, raw, machine=host)
        self.assertEqual(
            self.db.execute("SELECT machine FROM computers").fetchone()[0], wire_machine(host)
        )

    def test_newer_generation_wins_at_lower_revision(self):
        accept(self.db, batch([call(out=100)], revision=99))
        accept(self.db, batch([call(out=3)], generation=2), generation=2)
        hub_store.accept_work(self.db, [job()])
        (row,) = hub_scorecard.scorecard(self.db, TS, TS + 1)["rows"]
        self.assertEqual((row["calls"], row["out"]), (1, 3))
        revision = self.db.execute("SELECT generation,revision FROM calls").fetchone()
        self.assertEqual(revision, (2, 1))

    def test_work_conflict_and_replay_precede_disk_guard(self):
        hub_store.accept_work(self.db, [job()])
        with patch.object(hub_store.shutil, "disk_usage") as usage:
            usage.return_value.free = 0
            self.assertEqual(hub_store.accept_work(self.db, [job()])["unchanged"], 1)
            with self.assertRaisesRegex(hub_fields.HubError, "conflict"):
                hub_store.accept_work(self.db, [job("new-job"), job(outcome="failed")])
            usage.assert_not_called()
            with self.assertRaisesRegex(hub_fields.HubError, "unavailable"):
                hub_store.accept_work(self.db, [job("new-job")])
        self.assertEqual(self.db.execute("SELECT count(*) FROM hub_jobs").fetchone()[0], 1)

    def test_connection_opens_and_reads_during_write(self):
        def read():
            with closing(hub_store.connect(self.path)) as db:
                return db.execute("SELECT count(*) FROM hub_jobs").fetchone()[0]

        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            with hub_store._write(self.db):
                self.db.execute("INSERT INTO hub_jobs VALUES('fixture',1,'{}')")
                self.assertEqual(pool.submit(read).result(timeout=3), 0)
        self.assertEqual(self.db.execute("SELECT count(*) FROM hub_jobs").fetchone()[0], 1)

    def test_usage_disk_guard_and_exact_retry(self):
        raw = batch([call()])
        with patch.object(hub_store.shutil, "disk_usage") as usage:
            usage.return_value.free = hub_store.MIN_FREE_BYTES - 1
            with self.assertRaisesRegex(hub_fields.HubError, "unavailable"):
                accept(self.db, raw)
            self.assert_counts(self.db, 0)
            usage.return_value.free += 1
            receipt = accept(self.db, raw)
            usage.return_value.free = 0
            self.assertEqual(accept(self.db, raw), receipt)
        self.assert_counts(self.db, 1)

    def test_delivery_rejects_gaps_repeated_positions_and_wrong_computer(self):
        first = batch([call()])
        with self.assertRaisesRegex(hub_fields.HubError, "forbidden"):
            accept(self.db, first, machine="B")
        with self.assertRaisesRegex(hub_fields.HubError, "resync_required"):
            accept(self.db, batch([call()], first=2))
        self.assert_counts(self.db, 0)
        accept(self.db, first)
        with self.assertRaisesRegex(hub_fields.HubError, "resync_required"):
            accept(self.db, batch([call(out=99)]))
        self.assert_counts(self.db, 1)

    def test_same_usage_revision_with_different_content_is_atomic_conflict(self):
        accept(self.db, batch([call()], revision=2))
        raw = batch([call("x:another"), call(out=99)], first=2, revision=1)
        with self.assertRaisesRegex(hub_fields.HubError, "conflict"):
            accept(self.db, raw)
        self.assert_counts(self.db, 1)
        self.assertEqual(self.db.execute("SELECT out FROM calls").fetchone()[0], 10)

    def test_same_record_twice_in_one_batch_projects_only_newest_revision(self):
        accept(self.db, batch([call(out=100), call(out=3)]))
        self.assert_counts(self.db, 1)
        self.assertEqual(
            self.db.execute("SELECT delivered_through FROM computers").fetchone()[0], 2
        )
        self.assertEqual(self.db.execute("SELECT out FROM calls").fetchone()[0], 3)

    def test_job_fixed_fields_reject_a_higher_revision(self):
        hub_store.accept_work(self.db, [job()])
        for changes in (dict(agent="claude"), dict(model="gpt-5.5"), dict(started_at=TS + 1)):
            with self.subTest(changes=changes), self.assertRaisesRegex(
                hub_fields.HubError, "conflict"
            ):
                hub_store.accept_work(self.db, [job(revision=2, **changes)])
        self.assertEqual(self.db.execute("SELECT revision FROM hub_jobs").fetchone()[0], 1)

    def test_writing_connection_settings(self):
        for setting, value in (
            ("synchronous", 2),
            ("journal_mode", "wal"),
            ("wal_autocheckpoint", 16384),
            ("cache_size", -65536),
        ):
            with self.subTest(setting=setting):
                self.assertEqual(self.db.execute(f"PRAGMA {setting}").fetchone()[0], value)
        self.assertEqual(self.path.stat().st_mode & 0o777, 0o600)

    def test_moved_tiers_regroup_totals_only_at_a_server_start(self):
        def card(boundary):
            tier = dict(min_prompt_tokens=boundary, input=3)
            entry = dict(model="gpt-5.5", as_of="2026-01-01", source="fixture", input=1, output=1)
            return dict(entries=[dict(entry, cache_read=0, tiers=[tier])])

        hub_store.accept_work(self.db, [job()])
        raw = batch([dict(call(out=0), model="gpt-5.5", fresh_in=1_000_000)])
        remote = wire_machine(MACHINE)
        hub_store.accept_batch(
            self.db,
            raw,
            delivery_protocol.digest(raw),
            enrollment=remote,
            machine=remote,
            generation=1,
            card=card(2_000_000),
        )

        def cost(prices):
            result = hub_scorecard.scorecard(self.db, TS, TS + 1, prices)
            return result["rows"][0]["cost_low_usd"]

        self.assertEqual(cost(card(2_000_000)), 1.0)
        with self.assertRaisesRegex(hub_fields.HubError, "unavailable"):
            cost(card(500_000))
        with patch("sys.stderr", new_callable=io.StringIO) as log:
            hub_store.initialize(self.path, card(500_000))
            hub_store.initialize(self.path, card(500_000))
        self.assertEqual(log.getvalue(), "hub: price tiers moved, regrouped totals: gpt-5.5\n")
        self.assertEqual(cost(card(500_000)), 3.0)

    def test_another_kind_of_database_is_refused(self):
        other = self.path.with_name("ledger.db")
        with closing(store.connect(str(other))):
            pass
        with self.assertRaisesRegex(ValueError, "hub store"):
            hub_store.initialize(other)

    def test_job_agent_must_be_supported(self):
        with self.assertRaisesRegex(hub_fields.HubError, "bad_request"):
            hub_store.accept_work(self.db, [job(), job("another", agent="invented-person-project")])
        self.assertEqual(self.db.execute("SELECT count(*) FROM hub_jobs").fetchone()[0], 0)

    def test_batch_rejects_matching_nonrandom_enrollment_and_computer_ids(self):
        valid = delivery_protocol.decode(batch([call()]))
        remote = wire_machine(MACHINE)
        for field in ("enrollment_id", "installation_id"):
            for generation in ("1", "2"):
                with self.subTest(field=field, generation=generation):
                    envelope = dict(valid, destination_generation=generation)
                    envelope[field] = "invented-computer-name"
                    raw = delivery_protocol.encode(envelope)
                    with self.assertRaisesRegex(hub_fields.HubError, "forbidden"):
                        hub_store.accept_batch(
                            self.db,
                            raw,
                            delivery_protocol.digest(raw),
                            enrollment=envelope["enrollment_id"],
                            machine=envelope["installation_id"],
                            generation=1,
                        )
            self.assert_counts(self.db, 0)
        enrollment = wire_machine("independent-enrollment")
        raw = delivery_protocol.encode(dict(valid, enrollment_id=enrollment))
        receipt = hub_store.accept_batch(
            self.db,
            raw,
            delivery_protocol.digest(raw),
            enrollment=enrollment,
            machine=remote,
            generation=1,
        )
        self.assertEqual(receipt["enrollment_id"], enrollment)
