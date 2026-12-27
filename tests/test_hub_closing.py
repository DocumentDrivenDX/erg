"""Closing deletes calls older than 90 days and keeps their scorecard totals."""

import io
import json
import os
import select
import sqlite3
import subprocess
import sys
import unittest
from contextlib import redirect_stdout
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

import hub_reference
from test_hub_store import SESSION, TS, accept, batch, call, job, review, setup_hub, wire_machine

from erg import cli, delivery_protocol, hub_calls, hub_fields, hub_prices, hub_scorecard, hub_store

OTHER = "00000000-0000-4000-8000-000000000002"
ALONE = "00000000-0000-4000-8000-000000000003"
NOW = TS + 10 + hub_store.RETENTION_SECONDS + 1


def count(db, table="calls"):
    return db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


def codex_key(uid):
    return hub_calls.call_key("codex", "x:" + hub_fields.opaque_id(uid.partition(":")[2]))


class HubClosingTest(unittest.TestCase):
    def setUp(self):
        setup_hub(self)

    def card(self, name, payload):
        path = self.path.with_name(name)
        path.write_text(json.dumps(payload))
        override = patch.dict(os.environ, ERG_PRICE_LEDGER=str(path))
        override.start()
        self.addCleanup(override.stop)
        hub_store.initialize(self.path)
        return path

    def test_deleted_calls_do_not_return(self):
        raw = batch([call()])
        accept(self.db, raw)
        hub_store.accept_work(self.db, [job()])
        before = hub_scorecard.scorecard(self.db, TS, TS + 1)
        self.assertGreater(hub_store.close_expired(self.db, NOW), 0)
        self.assertEqual(count(self.db), 0)
        self.assertEqual(hub_scorecard.scorecard(self.db, TS, TS + 1), before)
        self.assertEqual(hub_store.close_expired(self.db, NOW), 0)
        accept(self.db, raw)
        moved = dict(call(), ts=TS + 1, session=OTHER)
        accept(self.db, batch([moved], first=2, revision=2))
        # Same generation and revision as the stored copy, with a different hash.
        accept(self.db, batch([dict(call(), out=99)], first=3, revision=1))
        self.assertEqual(count(self.db), 0)
        self.assertEqual(hub_scorecard.scorecard(self.db, TS, TS + 1), before)
        fresh = dict(call(uid="x:resp_2"), ts=TS + 1)
        accept(self.db, batch([dict(call(), ts=TS + 2), fresh], first=4, revision=4))
        accept(self.db, batch([dict(call(), out=4)], machine="B"), machine="B")
        self.assertEqual(count(self.db), 1)
        self.assertEqual(hub_scorecard.scorecard(self.db, TS, TS + 1), before)

    def test_open_job_keeps_its_calls(self):
        for link in ("shared call", "parent"):
            with self.subTest(link=link):
                setup_hub(self)
                if link == "shared call":
                    self.shared_call_holds()
                else:
                    self.parent_holds()

    def shared_call_holds(self):
        accept(self.db, batch([call()]))
        accept(self.db, batch([dict(call(), session=OTHER)], machine="B"), machine="B")
        accept(self.db, batch([dict(call("x:resp_2"), session=ALONE)], first=2, revision=2))
        hub_store.accept_work(
            self.db,
            [
                job(),
                job(
                    "open",
                    outcome="open",
                    finished_at=None,
                    sessions=[dict(tool="codex", session=OTHER)],
                ),
                job("alone", sessions=[dict(tool="codex", session=ALONE)]),
            ],
        )
        hub_store.close_expired(self.db, NOW)
        self.assertEqual(count(self.db), 2)
        closed = "SELECT 1 FROM closed_calls WHERE key=?"
        self.assertIsNone(self.db.execute(closed, (codex_key("x:resp_1"),)).fetchone())
        self.assertIsNotNone(self.db.execute(closed, (codex_key("x:resp_2"),)).fetchone())

    def parent_holds(self):
        child = dict(
            t="session",
            uid=f"codex:{OTHER}",
            ts=TS,
            tool="codex",
            session=OTHER,
            parent_session=SESSION,
        )
        accept(self.db, batch([call(), child]))
        accept(self.db, batch([dict(call("x:resp_2"), session=ALONE)], first=3, revision=3))
        hub_store.accept_work(
            self.db,
            [
                job(),
                job(
                    "open",
                    outcome="open",
                    finished_at=None,
                    sessions=[dict(tool="codex", session=OTHER)],
                ),
                job("alone", sessions=[dict(tool="codex", session=ALONE)]),
            ],
        )
        hub_store.close_expired(self.db, NOW)
        self.assertEqual(count(self.db), 1)
        remaining = self.db.execute(
            "SELECT s.session FROM calls c JOIN sessions s ON s.id=c.session"
        ).fetchone()
        self.assertEqual(remaining[0], SESSION)

    def test_settled_job_rejects_a_later_revision(self):
        stored = job(revision=2)
        accept(self.db, batch([call()]))
        hub_store.accept_work(self.db, [stored, review()])
        hub_store.close_expired(self.db, NOW)
        before = hub_scorecard.scorecard(self.db, TS, TS + 1)
        self.assertEqual(hub_store.accept_work(self.db, [stored])["unchanged"], 1)
        self.assertEqual(hub_store.accept_work(self.db, [job()])["older"], 1)
        with self.assertRaisesRegex(hub_fields.HubError, "conflict"):
            hub_store.accept_work(self.db, [job(revision=3, outcome="failed")])
        self.assertEqual(self.db.execute("SELECT revision FROM hub_jobs").fetchone()[0], 2)
        self.assertEqual(hub_store.accept_work(self.db, [review(2, verdict="pass")])["stored"], 1)
        after = hub_scorecard.scorecard(self.db, TS, TS + 1)
        self.assertEqual(after["rows"][0]["calls"], before["rows"][0]["calls"])
        self.assertEqual(after["rows"][0]["passed_first"], 1)
        self.assertEqual(before["rows"][0]["passed_first"], 0)

    def test_review_names_and_rowid_are_kept_apart(self):
        self.card(
            "review.json",
            dict(
                reviewer_valuation="observed_parent_model_range.v1",
                entries=[
                    dict(
                        model="gpt-5.5",
                        as_of="2026-01-01",
                        source="fixture",
                        input=1,
                        cache_read=0,
                        output=1,
                    )
                ],
            ),
        )
        child = dict(
            t="session",
            uid=f"codex:{OTHER}",
            ts=TS,
            tool="codex",
            session=OTHER,
            parent_session=SESSION,
        )
        review_call = dict(
            call(), model="codex-auto-review", session=OTHER, fresh_in=1_000_000, out=0
        )
        parent = dict(call(uid="x:parent"), model="gpt-5.5")
        accept(self.db, batch([child, review_call]))
        accept(self.db, batch([parent], first=3, revision=3))
        hub_store.accept_work(self.db, [job(sessions=[dict(tool="codex", session=OTHER)])])
        old_id, old_price = self.db.execute("SELECT call,low FROM review_prices").fetchone()
        self.assertEqual(old_id, 1)
        names = "SELECT name FROM review_models JOIN models ON id=model ORDER BY name"
        self.assertEqual(self.db.execute(names).fetchall(), [("gpt-5.5",)])
        hub_store.close_expired(self.db, NOW)
        self.assertEqual(count(self.db), 0)
        self.assertEqual(count(self.db, "review_prices"), 0)
        self.assertEqual(self.db.execute(names).fetchall(), [("gpt-5.5",)])
        again = dict(review_call, uid="x:resp_9", fresh_in=2_000_000)
        accept(self.db, batch([again], first=4, revision=4))
        accept(self.db, batch([dict(parent, uid="x:parent-2")], first=5, revision=5))
        new_id, new_price = self.db.execute(
            "SELECT c.id,p.low FROM calls c JOIN review_prices p ON p.call=c.id WHERE c.session="
            "(SELECT id FROM sessions WHERE session=?)",
            (OTHER,),
        ).fetchone()
        self.assertEqual(new_id, old_id)
        self.assertNotEqual(new_price, old_price)

    def test_new_job_gets_only_calls_that_fall_to_it(self):
        owned = job(model="gpt-5.5", finished_at=TS + 100)
        first = dict(call(out=10), model="gpt-5.5", ts=TS + 10, fresh_in=0)
        accept(self.db, batch([first]))
        hub_store.accept_work(self.db, [owned])
        hub_store.close_expired(self.db, TS + 100 + hub_store.RETENTION_SECONDS + 1)
        late = dict(call("x:resp_2", out=3), model="gpt-5.5", ts=TS + 20, fresh_in=0)
        accept(self.db, batch([late], first=2, revision=2))
        held = hub_scorecard.scorecard(self.db, TS, TS + 300)
        self.assertEqual(held["ambiguous_calls"], 0)
        self.assertEqual((held["rows"][0]["calls"], held["rows"][0]["out"]), (1, 10))
        hub_store.accept_work(
            self.db,
            [
                job(
                    "b",
                    model="gpt-5.5-pro",
                    started_at=TS + 50,
                    finished_at=TS + 200,
                )
            ],
        )
        overlap = dict(call("x:resp_3", out=4), model="gpt-5.5", ts=TS + 60, fresh_in=0)
        added = dict(call("x:resp_4", out=7), model="gpt-5.5", ts=TS + 150, fresh_in=0)
        accept(self.db, batch([overlap, added], first=3, revision=3))
        result = hub_scorecard.scorecard(self.db, TS, TS + 300)
        rows = {row["model"]: row for row in result["rows"]}
        self.assertEqual(result["ambiguous_calls"], 1)
        self.assertEqual((rows["gpt-5.5"]["calls"], rows["gpt-5.5"]["out"]), (1, 10))
        self.assertEqual((rows["gpt-5.5-pro"]["calls"], rows["gpt-5.5-pro"]["out"]), (1, 7))

    def test_ninety_days_is_the_minimum(self):
        retention = hub_store.RETENTION_SECONDS
        self.assertEqual(retention, 90 * 86400)
        cases = (
            ("exactly the retention", TS, TS - 2, TS - 1, TS + retention, 1),
            ("one second past it", TS, TS - 2, TS - 1, TS + retention + 1, 0),
            ("finished on the boundary", TS, TS, TS + retention, TS + 2 * retention, 1),
        )
        for name, call_ts, started, finished, now, kept in cases:
            with self.subTest(name=name):
                setup_hub(self)
                accept(self.db, batch([dict(call(), ts=call_ts)]))
                hub_store.accept_work(self.db, [job(started_at=started, finished_at=finished)])
                before = hub_scorecard.scorecard(self.db, started, started + 1)
                closed = hub_store.close_expired(self.db, now)
                self.assertEqual(count(self.db), kept)
                self.assertEqual(closed, 0 if kept else 1)
                self.assertEqual(hub_scorecard.scorecard(self.db, started, started + 1), before)

    def test_pruning_deletes_only_expired_calls_and_keeps_recent_rows_and_totals(self):
        """One pass drops raw calls older than 90 days, keeps newer rows untouched,
        and leaves every stored total exactly as it was."""
        cutoff = NOW - hub_store.RETENTION_SECONDS
        old_ts = cutoff - 120  # strictly older than 90 days
        recent_ts = cutoff + 3600  # comfortably inside the retention window
        accept(
            self.db,
            batch(
                [
                    dict(call("x:old-session", out=7), ts=old_ts),
                    dict(call("x:old-other", out=11), session=OTHER, ts=old_ts + 1),
                    dict(call("x:recent", out=5), session=ALONE, ts=recent_ts),
                ]
            ),
        )
        hub_store.accept_work(
            self.db,
            [
                job(
                    "old-a",
                    started_at=old_ts,
                    finished_at=old_ts + 10,
                    sessions=[dict(tool="codex", session=SESSION)],
                ),
                job(
                    "old-b",
                    started_at=old_ts + 1,
                    finished_at=old_ts + 11,
                    sessions=[dict(tool="codex", session=OTHER)],
                ),
                job(
                    "recent",
                    started_at=recent_ts,
                    finished_at=recent_ts + 10,
                    sessions=[dict(tool="codex", session=ALONE)],
                ),
            ],
        )
        windows = (
            (old_ts - 60, recent_ts + 60),
            (old_ts - 1, old_ts + 2),
            (recent_ts - 1, recent_ts + 60),
        )
        before = [hub_scorecard.scorecard(self.db, *window) for window in windows]
        self.assertEqual(count(self.db), 3)

        self.assertEqual(hub_store.close_expired(self.db, NOW), 2)

        remaining = self.db.execute(
            "SELECT s.session, c.ts, c.out FROM calls c JOIN sessions s ON s.id=c.session"
        ).fetchall()
        self.assertEqual(remaining, [(ALONE, recent_ts, 5)])
        self.assertEqual(count(self.db, "closed_jobs"), 2)
        for window, snapshot in zip(windows, before):
            self.assertEqual(hub_scorecard.scorecard(self.db, *window), snapshot)

    def test_closed_price_stays_when_the_card_changes(self):
        def prices(output):
            return dict(
                entries=[
                    dict(
                        model="gpt-5.5",
                        as_of="2026-01-01",
                        source="fixture",
                        input=0.1,
                        cache_read=0.25,
                        cache_write_5m=0.35,
                        cache_write_1h=1.5,
                        output=output,
                        tiers=[],
                    )
                ]
            )

        path = self.card("prices.json", prices(2.5))
        event = dict(call(), model="gpt-5.5", fresh_in=0, cache_read=0, cache_write=0, out=10)
        owned = job(model="gpt-5.5")
        raw = batch([event])
        old = hub_reference.connect(self.path.with_name("old.db"))
        self.addCleanup(old.close)
        digest = delivery_protocol.digest(raw)
        machine = wire_machine("A")
        hub_reference.accept_batch(
            old, raw, digest, enrollment=machine, machine=machine, generation=1
        )
        hub_reference.accept_work(old, [owned])
        accept(self.db, raw)
        hub_store.accept_work(self.db, [owned])
        hand = float(Decimal(25).scaleb(-6))
        before = hub_scorecard.scorecard(self.db, TS, TS + 1)
        self.assertEqual(before, hub_reference.scorecard(old, TS, TS + 1))
        self.assertEqual(before["rows"][0]["cost_low_usd"], hand)
        hub_store.close_expired(self.db, NOW)
        closed = hub_scorecard.scorecard(self.db, TS, TS + 1)
        self.assertEqual(closed, hub_reference.scorecard(old, TS, TS + 1))
        path.write_text(json.dumps(prices(5)))
        hub_store.initialize(self.path)
        after = hub_scorecard.scorecard(self.db, TS, TS + 1)
        self.assertEqual(after, closed)
        self.assertNotEqual(after["rows"][0]["cost_low_usd"], float(Decimal(50).scaleb(-6)))

    def test_kill_during_closing_keeps_or_drops_the_whole_group(self):
        """A kill before the commit leaves the group, and a kill after leaves it closed."""
        self.card(
            "review.json",
            dict(
                reviewer_valuation="observed_parent_model_range.v1",
                entries=[
                    dict(
                        model="gpt-5.5",
                        as_of="2026-01-01",
                        source="fixture",
                        input=1,
                        cache_read=0,
                        output=1,
                    )
                ],
            ),
        )
        child = dict(
            t="session",
            uid=f"codex:{OTHER}",
            ts=TS,
            tool="codex",
            session=OTHER,
            parent_session=SESSION,
        )
        review_call = dict(
            call(), model="codex-auto-review", session=OTHER, fresh_in=1_000_000, out=0
        )
        parent = dict(call(uid="x:parent"), model="gpt-5.5")
        accept(self.db, batch([child, review_call]))
        accept(self.db, batch([parent], first=3, revision=3))
        hub_store.accept_work(
            self.db,
            [
                job(
                    sessions=[
                        dict(tool="codex", session=OTHER),
                        dict(tool="codex", session=SESSION),
                    ]
                )
            ],
        )
        self.assertEqual(count(self.db), 2)
        self.assertEqual(count(self.db, "review_prices"), 1)
        before = hub_scorecard.scorecard(self.db, TS, TS + 1)
        command = [
            sys.executable,
            "-c",
            "import sqlite3, sys; from test_hub_store import CrashConnection; "
            "from erg import hub_store; hub_store.MIN_FREE_BYTES = 0; "
            "db = sqlite3.connect(sys.argv[1], factory=CrashConnection); "
            "db.stop_after_commit = sys.argv[2] == 'True'; "
            "hub_store.close_expired(db, int(sys.argv[3]))",
            str(self.path),
        ]
        paths = os.pathsep.join(
            (
                str(Path(__file__).resolve().parent),
                str(Path(hub_store.__file__).resolve().parent.parent),
            )
        )
        # The uncommitted kill has to run first: closing in between removes the commit.
        for committed in (False, True):
            with self.subTest(committed=committed):
                with subprocess.Popen(
                    [*command, str(committed), str(NOW)],
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    env=dict(os.environ, PYTHONPATH=paths),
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
                self.db.rollback()
                self.assertEqual(count(self.db), 0 if committed else 2)
                self.assertEqual(count(self.db, "review_prices"), 0 if committed else 1)
                self.assertEqual(count(self.db, "closed_jobs"), 1 if committed else 0)
                self.assertEqual(count(self.db, "closed_calls"), 2 if committed else 0)
                self.assertEqual(hub_scorecard.scorecard(self.db, TS, TS + 1), before)
        self.assertEqual(hub_store.close_expired(self.db, NOW), 0)

    def test_full_disk_closes_nothing(self):
        """A full database refuses the closing commit and leaves the totals unchanged."""
        accept(self.db, batch([call()]))
        hub_store.accept_work(self.db, [job()])
        before = hub_scorecard.scorecard(self.db, TS, TS + 1)
        self.db.execute("CREATE TABLE filler(n INTEGER)")
        self.db.commit()
        pages = self.db.execute("PRAGMA page_count").fetchone()[0]
        self.db.execute(f"PRAGMA max_page_count={pages}")

        def fill(sql, row):
            for number in range(100_000):
                try:
                    self.db.execute(sql, row(number))
                    self.db.commit()
                except sqlite3.DatabaseError as error:
                    self.db.rollback()
                    self.assertIn("full", str(error))
                    return
            self.fail("the page cap never refused a small insert")

        fill("INSERT INTO filler VALUES(?)", lambda number: (number,))
        # An empty table keeps its root page, which still has room for one closing row.
        zeros = (0, 0, 0, 0, 0, 0, 0, 0, 0)
        fill(
            "INSERT INTO closed_jobs VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            lambda number: (str(number), *zeros, None, None),
        )
        fill(
            "INSERT INTO closed_calls VALUES(?)",
            lambda number: (number.to_bytes(4, "little"),),
        )
        fill("INSERT INTO closed_ambiguous VALUES(?,?)", lambda number: (str(number), 0))
        with self.assertRaises(hub_fields.HubError) as caught:
            hub_store.close_expired(self.db, NOW)
        self.assertEqual(caught.exception.status, 503)
        self.assertEqual(count(self.db), 1)
        (real,) = self.db.execute("SELECT job_id FROM hub_jobs").fetchone()
        self.assertIsNone(
            self.db.execute("SELECT 1 FROM closed_jobs WHERE job_id=?", (real,)).fetchone()
        )
        self.db.execute("DELETE FROM closed_jobs")
        self.db.execute("DELETE FROM closed_calls")
        self.db.execute("DELETE FROM closed_ambiguous")
        self.db.commit()
        self.assertEqual(count(self.db, "closed_jobs"), 0)
        self.assertEqual(hub_scorecard.scorecard(self.db, TS, TS + 1), before)
        self.db.execute(f"PRAGMA max_page_count={pages + 1000}")
        self.db.execute("DROP TABLE filler")
        self.assertEqual(hub_store.close_expired(self.db, NOW), 1)
        self.assertEqual(count(self.db), 0)
        self.assertEqual(hub_scorecard.scorecard(self.db, TS, TS + 1), before)

    def test_huge_token_sums_do_not_stop_closing(self):
        """Two legal counts sum past 2^63 and must not leave later groups unclosed."""
        big = 2**62 + 1
        accept(self.db, batch([call("x:a", big), call("x:b", big)]))
        accept(self.db, batch([dict(call("x:c"), session=OTHER)], first=3, revision=3))
        hub_store.accept_work(
            self.db,
            [job(), job("j2", sessions=[dict(tool="codex", session=OTHER)])],
        )
        before = hub_scorecard.scorecard(self.db, TS, TS + 1)
        self.assertEqual(before["rows"][0]["out"], big * 2 + 10)
        self.assertEqual(hub_store.close_expired(self.db, NOW), 2)
        self.assertEqual(count(self.db), 0)
        self.assertEqual(count(self.db, "closed_jobs"), 2)
        stored = sorted(int(row[0]) for row in self.db.execute("SELECT out FROM closed_jobs"))
        self.assertEqual(stored, [10, big * 2])
        self.assertEqual(hub_scorecard.scorecard(self.db, TS, TS + 1), before)

    def test_closing_prices_with_the_servers_card(self):
        """A card file changed under a running server must not reprice a closing."""
        path = self.card(
            "server-prices.json",
            dict(
                entries=[
                    dict(
                        model="gpt-5.5",
                        as_of="2026-01-01",
                        source="fixture",
                        input=0.1,
                        cache_read=0.25,
                        cache_write_5m=0.35,
                        cache_write_1h=1.5,
                        output=2.5,
                        tiers=[],
                    )
                ]
            ),
        )
        server_card = hub_prices.load()
        accept(self.db, batch([dict(call(), model="gpt-5.5", fresh_in=0, out=10)]))
        hub_store.accept_work(self.db, [job(model="gpt-5.5")])
        before = hub_scorecard.scorecard(self.db, TS, TS + 1, server_card)
        self.assertEqual(before["rows"][0]["cost_low_usd"], float(Decimal(25).scaleb(-6)))
        path.write_text(path.read_text().replace('"output": 2.5', '"output": 5'))
        hub_store.close_expired(self.db, NOW, server_card)
        after = hub_scorecard.scorecard(self.db, TS, TS + 1, server_card)
        self.assertEqual(after, before)
        self.assertNotEqual(after["rows"][0]["cost_low_usd"], float(Decimal(50).scaleb(-6)))

    def test_dropped_late_calls_are_counted_in_status(self):
        """Count each dropped call and its tokens when it is dropped, and show that in status.

        An unclaimed session, a later call inside a settled job's window, a call outside
        that window, a session that arrives only after its job closed, and a newer copy of
        a closed key are all dropped. The scorecard does not gain them.
        """
        saved = call("x:saved", 10)
        accept(
            self.db,
            batch([dict(call("x:other", 4), session=OTHER), saved]),
        )
        hub_store.accept_work(
            self.db,
            [job(), job("early", sessions=[dict(tool="codex", session=ALONE)])],
        )
        before = hub_scorecard.scorecard(self.db, TS, TS + 1)
        self.assertEqual(before["rows"][0]["jobs_without_usage"], 1)
        self.assertEqual(hub_store.status(self.db)["late_calls"], 0)
        hub_store.close_expired(self.db, NOW)
        self.assertEqual(count(self.db), 0)
        self.assertEqual(count(self.db, "closed_jobs"), 2)
        self.assertEqual(hub_store.status(self.db), self.late(1, 4))
        self.assertEqual(hub_scorecard.scorecard(self.db, TS, TS + 1), before)
        accept(
            self.db,
            batch(
                [
                    dict(call("x:inside", 7), ts=TS + 5),
                    dict(call("x:outside", 1), ts=TS - 1),
                    dict(call("x:alone", 3), session=ALONE),
                ],
                first=3,
                revision=3,
            ),
        )
        self.assertEqual(count(self.db), 3)
        self.assertEqual(hub_store.status(self.db), self.late(1, 4))
        hub_store.close_expired(self.db, NOW)
        self.assertEqual(count(self.db), 0)
        self.assertEqual(hub_store.status(self.db), self.late(4, 15))
        self.assertEqual(
            sorted(int(value) for (value,) in self.db.execute("SELECT out FROM closed_jobs")),
            [0, 10],
        )
        self.assertEqual(hub_scorecard.scorecard(self.db, TS, TS + 1), before)
        resent = batch([dict(call("x:saved", 9), ts=TS + 2)], first=6, revision=6)
        accept(self.db, resent)
        self.assertEqual(count(self.db), 0)
        self.assertEqual(hub_store.status(self.db), self.late(5, 24))
        accept(self.db, resent)
        self.assertEqual(hub_store.status(self.db), self.late(5, 24))
        self.assertEqual(hub_scorecard.scorecard(self.db, TS, TS + 1), before)
        buffer = io.StringIO()
        with redirect_stdout(buffer):
            cli.main(["hub", "status", "--database", str(self.path)])
        self.assertEqual(json.loads(buffer.getvalue()), hub_store.status(self.db))

    def late(self, calls, out):
        return dict(
            late_calls=calls,
            late_fresh_in=calls * 2,
            late_cache_read=0,
            late_cache_write=0,
            late_out=out,
            closing=dict(
                enabled=True,
                last_run_at=None,
                last_closed_groups=0,
                last_skipped_at=None,
                last_skip_reason=None,
            ),
            held_groups=[],
        )

    def test_closing_does_not_reread_every_job(self):
        """The writer is not asked for every job or call. The scan reads a snapshot."""
        events, jobs = [], []
        for number in range(3):
            session = f"00000000-0000-4000-8000-{number:012d}"
            events.append(dict(call(f"x:n{number}"), session=session))
            jobs.append(job(f"j{number}", sessions=[dict(tool="codex", session=session)]))
        accept(self.db, batch(events))
        hub_store.accept_work(self.db, jobs)
        scans = []

        def trace(sql):
            if sql and (("FROM hub_jobs" in sql and "WHERE" not in sql) or "ORDER BY key" in sql):
                scans.append(sql)

        self.db.set_trace_callback(trace)
        try:
            self.assertEqual(hub_store.close_expired(self.db, NOW), 3)
        finally:
            self.db.set_trace_callback(None)
        self.assertEqual(count(self.db), 0)
        self.assertEqual(scans, [])

    def test_a_changed_group_is_left_for_the_next_pass(self):
        """A link that appeared after the group was chosen keeps that snapshot from closing."""
        cutoff = NOW - hub_store.RETENTION_SECONDS

        def refuse(job_ids, names):
            numbers = tuple(
                self.db.execute("SELECT id FROM sessions WHERE session=?", (name,)).fetchone()[0]
                for name in names
            )
            self.assertFalse(
                hub_store._close_one(self.db, job_ids, numbers, cutoff, hub_prices.load())
            )

        with self.subTest(link="open job"):
            setup_hub(self)
            accept(self.db, batch([call()]))
            hub_store.accept_work(self.db, [job()])
            hub_store.accept_work(self.db, [job("open", outcome="open", finished_at=None)])
            refuse((hub_fields.opaque_id("j1"),), (SESSION,))
            self.assertEqual(count(self.db), 1)
            self.assertEqual(count(self.db, "closed_jobs"), 0)
        with self.subTest(link="shared call"):
            setup_hub(self)
            accept(self.db, batch([call()]))
            accept(self.db, batch([dict(call(), session=OTHER)], machine="B"), machine="B")
            refuse((), (SESSION,))
            self.assertEqual(count(self.db), 2)
        with self.subTest(link="parent"):
            setup_hub(self)
            accept(self.db, batch([call()]))
            child = dict(
                t="session",
                uid=f"codex:{OTHER}",
                ts=TS,
                tool="codex",
                session=OTHER,
                parent_session=SESSION,
            )
            accept(
                self.db,
                batch([child, dict(call("x:child"), session=OTHER)], first=2, revision=2),
            )
            refuse((), (SESSION,))
            self.assertEqual(count(self.db), 2)

    def test_closing_runs_below_the_free_space_guard(self):
        """The 5 GB guard is for new data. Closing still runs, and a new batch does not."""
        accept(self.db, batch([call()]))
        hub_store.accept_work(self.db, [job()])
        before = hub_scorecard.scorecard(self.db, TS, TS + 1)
        with patch.object(hub_store.shutil, "disk_usage") as disk:
            disk.return_value.free = hub_store.MIN_FREE_BYTES - 1
            self.assertEqual(hub_store.close_expired(self.db, NOW), 1)
            self.assertEqual(count(self.db), 0)
            self.assertEqual(hub_scorecard.scorecard(self.db, TS, TS + 1), before)
            with self.assertRaises(hub_fields.HubError) as caught:
                accept(self.db, batch([call("x:more")], first=2, revision=2))
            self.assertEqual(caught.exception.status, 503)
        self.assertEqual(count(self.db), 0)

    def test_open_job_holds_a_session_before_it_exists(self):
        """Jobs that name the same missing session are one group, and a late open job holds it."""
        finished = job(finished_at=TS + 100)
        opened = job("open", outcome="open", finished_at=None, started_at=TS + 50)
        now = TS + 100 + hub_store.RETENTION_SECONDS + 1
        with self.subTest(when="both known"):
            setup_hub(self)
            hub_store.accept_work(self.db, [finished, opened])
            groups = hub_store._groups(self.db)
            self.assertEqual(len(groups), 1)
            self.assertEqual(len(groups[0][0]), 2)
            self.assertEqual(hub_store.close_expired(self.db, now), 0)
            self.assertEqual(count(self.db, "closed_jobs"), 0)
            accept(
                self.db,
                batch(
                    [
                        dict(call("x:for-j1", out=11), ts=TS + 10),
                        dict(call("x:for-j2", out=22), ts=TS + 200),
                    ]
                ),
            )
            row = hub_scorecard.scorecard(self.db, TS, TS + 300)["rows"][0]
            self.assertEqual(row["calls"], 2)
            self.assertEqual(row["out"], 33)
            self.assertEqual(row["jobs_without_usage"], 0)
            self.assertEqual(hub_store.close_expired(self.db, now), 0)
            self.assertEqual(count(self.db), 2)
            self.assertEqual(hub_store.status(self.db)["late_calls"], 0)
        with self.subTest(when="open job arrives before close"):
            setup_hub(self)
            hub_store.accept_work(self.db, [finished])
            groups = hub_store._groups(self.db)
            hub_store.accept_work(self.db, [opened])
            saved = hub_store._close_one(
                self.db, groups[0][0], groups[0][1], TS + 101, hub_prices.load()
            )
            self.assertFalse(saved)
            self.assertEqual(count(self.db, "closed_jobs"), 0)

    def test_initialize_restores_job_session_links(self):
        """A layout 1 file that predates the session index gets those links on startup."""
        opened = job("open-pre", outcome="open", finished_at=None)
        self.db.execute(
            "INSERT INTO hub_jobs(job_id,revision,record) VALUES(?,1,?)",
            (opened["job_id"], json.dumps(opened)),
        )
        self.db.execute(
            "INSERT INTO hub_jobs(job_id,revision,record) VALUES(?,1,?)",
            ("sha256:" + "ab" * 32, "{}"),
        )
        self.db.execute("DROP TABLE hub_job_sessions")
        self.db.commit()
        hub_store.initialize(self.path)
        self.assertEqual(hub_store.LAYOUT, 1)
        self.assertEqual(self.db.execute("PRAGMA user_version").fetchone()[0], 1)
        links = self.db.execute("SELECT job_id,tool,session FROM hub_job_sessions").fetchall()
        self.assertEqual(links, [(opened["job_id"], "codex", SESSION)])
        accept(self.db, batch([call("x:lost", out=42)]))
        sid = self.db.execute("SELECT id FROM sessions WHERE session=?", (SESSION,)).fetchone()[0]
        saved = hub_store._close_one(
            self.db, (), (sid,), NOW - hub_store.RETENTION_SECONDS, hub_prices.load()
        )
        self.assertFalse(saved)
        self.assertEqual(count(self.db), 1)

    def test_group_scan_does_not_see_an_uncommitted_job(self):
        """A job inserted in a write that rolls back is invisible to the group scan."""
        ghost = job("ghost")
        with self.assertRaises(hub_fields.HubError):
            with hub_store._write(self.db):
                self.db.execute(
                    "INSERT INTO hub_jobs(job_id,revision,record) VALUES(?,?,?)",
                    (ghost["job_id"], 1, json.dumps(ghost)),
                )
                with hub_store._read_snapshot(self.db) as snap:
                    seen = {row[0] for row in snap.execute("SELECT job_id FROM hub_jobs")}
                self.assertNotIn(ghost["job_id"], seen)
                raise hub_fields.HubError(503, "unavailable")
        self.assertIsNone(
            self.db.execute("SELECT 1 FROM hub_jobs WHERE job_id=?", (ghost["job_id"],)).fetchone()
        )
