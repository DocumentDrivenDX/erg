"""Daily closing task, clock safety checks, held-open status and concurrency."""

import io
import json
import os
import select
import ssl
import subprocess
import sys
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from test_hub_end_to_end import HubServerCase
from test_hub_store import SESSION, TS, accept, batch, call, job, setup_hub

from erg import (
    cli,
    delivery_protocol,
    hub_fields,
    hub_http,
    hub_scorecard,
    hub_store,
    store,
)

NOW = TS + 10 + hub_store.RETENTION_SECONDS + 1
RECENT_SESSION = "00000000-0000-4000-8000-000000000010"
SECOND_SESSION = "00000000-0000-4000-8000-000000000011"
THIRD_SESSION = "00000000-0000-4000-8000-000000000012"
FOURTH_SESSION = "00000000-0000-4000-8000-000000000013"
FIFTH_SESSION = "00000000-0000-4000-8000-000000000014"
SIXTH_SESSION = "00000000-0000-4000-8000-000000000015"


def count(db, table="calls"):
    return db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


class DailyClosingStoreTest(unittest.TestCase):
    def setUp(self):
        setup_hub(self)

    def seed_old_and_recent(self, *, recent_ts=NOW - 60):
        accept(
            self.db,
            batch(
                [
                    call("x:old-1", out=10),
                    dict(call("x:recent-1", out=5), session=RECENT_SESSION, ts=recent_ts),
                ]
            ),
        )
        hub_store.accept_work(self.db, [job("j1")])

    def test_clock_check_skips_jumps_and_stale_calls(self):
        """Forward/backward clock jumps, rollback before last run, and stale calls skip closing."""
        self.seed_old_and_recent()
        before = hub_scorecard.scorecard(self.db, TS, TS + 1)

        # 1. Forward jump (>1h ahead of monotonic prediction): skips and does not advance last_run_at.
        result = hub_store.run_daily_closing(
            self.db,
            now=NOW + hub_store.CLOCK_TOLERANCE_SECONDS + 1,
            monotonic=100.0,
            start_wall=NOW - 100.0,
            start_monotonic=0.0,
        )
        self.assertEqual(result, dict(ran=False, closed=0, skip_reason="clock_ahead"))
        self.assertEqual(count(self.db), 2)
        closing_state = hub_store.status(self.db, now=NOW)["closing"]
        self.assertIsNone(closing_state["last_run_at"])
        self.assertEqual(closing_state["last_skip_reason"], "clock_ahead")
        self.assertEqual(
            closing_state["last_skipped_at"], NOW + hub_store.CLOCK_TOLERANCE_SECONDS + 1
        )

        # 2. Backward jump (>1h behind monotonic prediction): skips and records why.
        result = hub_store.run_daily_closing(
            self.db,
            now=NOW - hub_store.CLOCK_TOLERANCE_SECONDS - 1,
            monotonic=100.0,
            start_wall=NOW - 100.0,
            start_monotonic=0.0,
        )
        self.assertEqual(result, dict(ran=False, closed=0, skip_reason="clock_behind"))
        self.assertEqual(count(self.db), 2)
        self.assertEqual(
            hub_store.status(self.db, now=NOW)["closing"]["last_skip_reason"], "clock_behind"
        )

        # 3. Clock back to normal: closes the expired group, persists last_run_at, clears skip reason.
        result = hub_store.run_daily_closing(
            self.db,
            now=NOW,
            monotonic=100.0,
            start_wall=NOW - 100.0,
            start_monotonic=0.0,
        )
        self.assertEqual(result, dict(ran=True, closed=1, skip_reason=None))
        self.assertEqual(count(self.db), 1)
        self.assertEqual(hub_scorecard.scorecard(self.db, TS, TS + 1), before)
        closing_state = hub_store.status(self.db, now=NOW)["closing"]
        self.assertEqual(closing_state["last_run_at"], NOW)
        self.assertEqual(closing_state["last_closed_groups"], 1)
        self.assertIsNone(closing_state["last_skip_reason"])
        self.assertIsNone(closing_state["last_skipped_at"])

        # 4. Restart with wall clock jumped backward below persisted last_run_at (zero monotonic drift).
        accept(
            self.db,
            batch([dict(call("x:old-2", out=3), session=SECOND_SESSION)], first=3, revision=3),
        )
        result = hub_store.run_daily_closing(
            self.db,
            now=NOW - 1,
            monotonic=5.0,
            start_wall=NOW - 6.0,
            start_monotonic=0.0,
        )
        self.assertEqual(result, dict(ran=False, closed=0, skip_reason="clock_before_last_run"))
        self.assertEqual(count(self.db), 2)
        closing_state = hub_store.status(self.db, now=NOW)["closing"]
        self.assertEqual(closing_state["last_run_at"], NOW)
        self.assertEqual(closing_state["last_skip_reason"], "clock_before_last_run")

        # 5. Forward jump across restart / idle hub: newest call > 7 days older than now skips;
        # exact 7-day boundary passes.
        stale_now = (NOW - 60) + hub_store.MAX_NEWEST_CALL_AGE + 1
        result = hub_store.run_daily_closing(
            self.db,
            now=stale_now,
            monotonic=10.0,
            start_wall=stale_now - 10.0,
            start_monotonic=0.0,
        )
        self.assertEqual(result, dict(ran=False, closed=0, skip_reason="newest_call_too_old"))
        self.assertEqual(count(self.db), 2)
        self.assertEqual(
            hub_store.status(self.db, now=stale_now)["closing"]["last_skip_reason"],
            "newest_call_too_old",
        )

        boundary_now = (NOW - 60) + hub_store.MAX_NEWEST_CALL_AGE
        result = hub_store.run_daily_closing(
            self.db,
            now=boundary_now,
            monotonic=10.0,
            start_wall=boundary_now - 10.0,
            start_monotonic=0.0,
        )
        self.assertEqual(result, dict(ran=True, closed=1, skip_reason=None))
        self.assertEqual(count(self.db), 1)
        self.assertEqual(
            hub_store.status(self.db, now=boundary_now)["closing"]["last_run_at"], boundary_now
        )

        # 6. Empty calls table skips with no_calls instead of settling an unsettled job early.
        setup_hub(self)
        hub_store.accept_work(self.db, [job("no-usage")])
        result = hub_store.run_daily_closing(
            self.db,
            now=NOW,
            monotonic=10.0,
            start_wall=NOW - 10.0,
            start_monotonic=0.0,
        )
        self.assertEqual(result, dict(ran=False, closed=0, skip_reason="no_calls"))
        self.assertEqual(count(self.db, "closed_jobs"), 0)
        self.assertEqual(
            hub_store.status(self.db, now=NOW)["closing"]["last_skip_reason"], "no_calls"
        )

    def test_status_lists_groups_held_open_and_why(self):
        """Status lists every group held open >90d with its holder, excluding recent/ready/settled."""
        cutoff = NOW - hub_store.RETENTION_SECONDS
        # Group 1 (oldest): finished >90d ago, held open by a newer open job in the same session.
        # Group 2: stuck open job started >90d ago with no calls.
        # Group 3: old call (>90d) held open by a terminal job finished within 90d.
        # Group 4: unclaimed session with an old call (>90d) held open by a recent call.
        # Excluded Group 5: recent open job (<90d) with recent call.
        # Excluded Group 6: ready-to-close group (finished >90d ago, old call, nothing holding it).
        # Excluded Group 7: settled group (already closed).
        accept(
            self.db,
            batch(
                [
                    dict(call("x:g1-old"), session=SESSION, ts=cutoff - 500),
                    dict(call("x:g3-old"), session=THIRD_SESSION, ts=cutoff - 300),
                    dict(call("x:g4-old"), session=FOURTH_SESSION, ts=cutoff - 200),
                    dict(call("x:g4-new"), session=FOURTH_SESSION, ts=cutoff + 50),
                    dict(call("x:g5-new"), session=FIFTH_SESSION, ts=cutoff),
                    dict(call("x:g6-ready"), session=SIXTH_SESSION, ts=cutoff - 100),
                ]
            ),
        )
        j1_old = job("g1-old", started_at=cutoff - 500, finished_at=cutoff - 400)
        j1_open = job(
            "g1-open",
            outcome="open",
            started_at=cutoff + 10,
            finished_at=None,
            sessions=[dict(tool="codex", session=SESSION)],
        )
        j2_stuck = job(
            "g2-stuck",
            outcome="open",
            started_at=cutoff - 350,
            finished_at=None,
            sessions=[dict(tool="codex", session=SECOND_SESSION)],
        )
        j3_recent = job(
            "g3-recent",
            outcome="finished",
            started_at=cutoff - 300,
            finished_at=cutoff + 20,
            sessions=[dict(tool="codex", session=THIRD_SESSION)],
        )
        j5_boundary = job(
            "g5-boundary",
            outcome="open",
            started_at=cutoff,
            finished_at=None,
            sessions=[dict(tool="codex", session=FIFTH_SESSION)],
        )
        j6_ready = job(
            "g6-ready",
            outcome="finished",
            started_at=cutoff - 100,
            finished_at=cutoff - 50,
            sessions=[dict(tool="codex", session=SIXTH_SESSION)],
        )
        hub_store.accept_work(
            self.db, [j1_old, j1_open, j2_stuck, j3_recent, j5_boundary, j6_ready]
        )

        report = hub_store.status(self.db, now=NOW)
        held = report["held_groups"]
        self.assertEqual(len(held), 4)
        self.assertEqual(
            [item["oldest_at"] for item in held],
            [cutoff - 500, cutoff - 350, cutoff - 300, cutoff - 200],
        )

        self.assertEqual(held[0]["jobs"], sorted([j1_old["job_id"], j1_open["job_id"]]))
        self.assertEqual(held[0]["calls"], 1)
        self.assertEqual(
            held[0]["held_by"],
            dict(
                reason="open_job", job_id=j1_open["job_id"], outcome="open", started_at=cutoff + 10
            ),
        )

        self.assertEqual(held[1]["jobs"], [j2_stuck["job_id"]])
        self.assertEqual(held[1]["sessions"], [dict(tool="codex", session=SECOND_SESSION)])
        self.assertEqual(held[1]["calls"], 0)
        self.assertEqual(
            held[1]["held_by"],
            dict(
                reason="open_job",
                job_id=j2_stuck["job_id"],
                outcome="open",
                started_at=cutoff - 350,
            ),
        )

        self.assertEqual(held[2]["jobs"], [j3_recent["job_id"]])
        self.assertEqual(
            held[2]["held_by"],
            dict(
                reason="recent_job",
                job_id=j3_recent["job_id"],
                outcome="finished",
                finished_at=cutoff + 20,
            ),
        )

        self.assertEqual(held[3]["jobs"], [])
        self.assertEqual(held[3]["sessions"], [dict(tool="codex", session=FOURTH_SESSION)])
        self.assertEqual(held[3]["calls"], 2)
        self.assertEqual(held[3]["held_by"]["reason"], "recent_call")
        self.assertEqual(held[3]["held_by"]["session"], FOURTH_SESSION)
        self.assertEqual(held[3]["held_by"]["ts"], cutoff + 50)

        # CLI opens read-only and matches hub_store.status, even on a layout-1 DB predating hub_closing.
        self.db.execute("DROP TABLE hub_closing")
        self.db.commit()
        buffer = io.StringIO()
        with patch.object(hub_store.time, "time", return_value=float(NOW)), redirect_stdout(buffer):
            cli.main(["hub", "status", "--database", str(self.path)])
        self.assertEqual(json.loads(buffer.getvalue()), report)
        # Read-only CLI did not recreate hub_closing.
        self.assertIsNone(
            self.db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='hub_closing'"
            ).fetchone()
        )

    def test_crash_during_daily_task_recovers_remaining_groups(self):
        """A crash before or after the first group commit preserves totals and resumes cleanly."""
        accept(
            self.db,
            batch(
                [
                    call("x:g1", out=11),
                    dict(call("x:g2", out=22), session=SECOND_SESSION),
                    dict(call("x:recent", out=5), session=RECENT_SESSION, ts=NOW - 30),
                ]
            ),
        )
        hub_store.accept_work(
            self.db,
            [
                job("g1", sessions=[dict(tool="codex", session=SESSION)]),
                job("g2", sessions=[dict(tool="codex", session=SECOND_SESSION)]),
            ],
        )
        before = hub_scorecard.scorecard(self.db, TS, TS + 1)
        command = [
            sys.executable,
            "-c",
            "import sqlite3, sys; from test_hub_store import CrashConnection; "
            "from erg import hub_store; hub_store.MIN_FREE_BYTES = 0; "
            "db = sqlite3.connect(sys.argv[1], factory=CrashConnection); "
            "db.stop_after_commit = sys.argv[2] == 'True'; "
            "now = int(sys.argv[3]); "
            "hub_store.run_daily_closing(db, now=now, monotonic=10.0, start_wall=now-10.0, start_monotonic=0.0)",
            str(self.path),
        ]
        paths = os.pathsep.join(
            (
                str(Path(__file__).resolve().parent),
                str(Path(hub_store.__file__).resolve().parent.parent),
            )
        )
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
                        self.assertEqual(
                            child.stdout.readline(), b"at commit boundary\n", child.poll()
                        )
                    finally:
                        if child.poll() is None:
                            child.kill()
                        child.communicate(timeout=10)
                self.db.rollback()
                self.assertEqual(count(self.db), 2 if committed else 3)
                self.assertEqual(count(self.db, "closed_jobs"), 1 if committed else 0)
                self.assertIsNone(hub_store.status(self.db, now=NOW)["closing"]["last_run_at"])
                self.assertEqual(hub_scorecard.scorecard(self.db, TS, TS + 1), before)

        # Restarted daily task finishes the remaining expired group and persists last_run_at.
        resumed = hub_store.run_daily_closing(
            self.db,
            now=NOW,
            monotonic=10.0,
            start_wall=NOW - 10.0,
            start_monotonic=0.0,
        )
        self.assertEqual(resumed, dict(ran=True, closed=1, skip_reason=None))
        self.assertEqual(count(self.db), 1)
        self.assertEqual(count(self.db, "closed_jobs"), 2)
        self.assertEqual(hub_store.status(self.db, now=NOW)["closing"]["last_run_at"], NOW)
        self.assertEqual(hub_scorecard.scorecard(self.db, TS, TS + 1), before)

    def test_two_separate_connections_racing_daily_closing(self):
        """Two concurrent daily closing runs on separate connections close each group once."""
        events = [dict(call("x:recent", out=1), session=RECENT_SESSION, ts=NOW - 10)]
        jobs = []
        for idx in range(6):
            session = f"00000000-0000-4000-8000-{idx + 100:012d}"
            events.append(dict(call(f"x:r-{idx}", out=idx + 1), session=session))
            jobs.append(job(f"r-{idx}", sessions=[dict(tool="codex", session=session)]))
        # Add one unclaimed old call so late_calls is incremented once across both runners.
        events.append(dict(call("x:unclaimed", out=7), session=SECOND_SESSION))
        accept(self.db, batch(events))
        hub_store.accept_work(self.db, jobs)
        before = hub_scorecard.scorecard(self.db, TS, TS + 1)

        barrier = threading.Barrier(2)

        def run_once():
            with closing(hub_store.connect(self.path)) as conn:
                barrier.wait(timeout=5)
                return hub_store.run_daily_closing(
                    conn,
                    now=NOW,
                    monotonic=10.0,
                    start_wall=NOW - 10.0,
                    start_monotonic=0.0,
                )

        with ThreadPoolExecutor(max_workers=2) as pool:
            first, second = [
                future.result(timeout=10)
                for future in (pool.submit(run_once), pool.submit(run_once))
            ]
        self.assertTrue(first["ran"] and second["ran"])
        self.assertEqual(first["closed"] + second["closed"], 7)
        self.assertEqual(count(self.db), 1)
        self.assertEqual(count(self.db, "closed_jobs"), 6)
        report = hub_store.status(self.db, now=NOW)
        self.assertEqual((report["late_calls"], report["late_out"]), (1, 7))
        self.assertEqual(report["closing"]["last_run_at"], NOW)
        self.assertEqual(hub_scorecard.scorecard(self.db, TS, TS + 1), before)

    def test_future_dated_call_does_not_bypass_newest_call_gate(self):
        """A future-dated call cannot hide a fast host clock from the 7-day newest-call gate."""
        real_now = TS + 75 * 86400
        fast_now = real_now + 20 * 86400
        accept(
            self.db,
            batch(
                [
                    call("x:not-expired-yet", out=10),
                    dict(call("x:real-recent", out=5), session=RECENT_SESSION, ts=real_now),
                    dict(
                        call("x:future-skewed", out=2),
                        session=SECOND_SESSION,
                        ts=real_now + 30 * 86400,
                    ),
                ]
            ),
        )
        hub_store.accept_work(self.db, [job("j1")])
        result = hub_store.run_daily_closing(
            self.db,
            now=fast_now,
            monotonic=10.0,
            start_wall=fast_now - 10.0,
            start_monotonic=0.0,
        )
        self.assertEqual(result, dict(ran=False, closed=0, skip_reason="newest_call_too_old"))
        self.assertEqual(count(self.db), 3)
        self.assertEqual(count(self.db, "closed_jobs"), 0)
        closing_state = hub_store.status(self.db, now=fast_now)["closing"]
        self.assertIsNone(closing_state["last_run_at"])
        self.assertEqual(closing_state["last_skip_reason"], "newest_call_too_old")

        # When every call in the store is in the future, closing also refuses to run.
        setup_hub(self)
        accept(
            self.db,
            batch([dict(call("x:only-future", out=1), session=SECOND_SESSION, ts=NOW + 86400)]),
        )
        hub_store.accept_work(self.db, [job("j-future")])
        result = hub_store.run_daily_closing(
            self.db,
            now=NOW,
            monotonic=10.0,
            start_wall=NOW - 10.0,
            start_monotonic=0.0,
        )
        self.assertEqual(result, dict(ran=False, closed=0, skip_reason="no_calls"))
        self.assertEqual(count(self.db, "closed_jobs"), 0)


class DailyClosingServerTest(HubServerCase):
    def setUp(self):
        self.wall = float(NOW)
        self.mono = 100.0
        wall_patch = patch.object(hub_http.time, "time", side_effect=lambda: self.wall)
        mono_patch = patch.object(hub_http.time, "monotonic", side_effect=lambda: self.mono)
        wall_patch.start()
        mono_patch.start()
        self.addCleanup(wall_patch.stop)
        self.addCleanup(mono_patch.stop)
        super().setUp()

    def test_daily_closing_runs_in_server_and_respects_disabled_switch(self):
        """The running server executes daily closing automatically and honors the restore switch."""
        hub_store.set_closing_enabled(self.server.writer, False)
        self.append(
            call("x:old-srv", out=15),
            dict(call("x:new-srv", out=5), session=RECENT_SESSION, ts=NOW - 30),
        )
        self.send()
        self.work()
        before = self.score()

        # Spin up a fresh server with a short close_interval on the same DB.
        self.server.shutdown()
        self.server.server_close()
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(self.cert, self.key)

        class FastServer(hub_http.Server):
            close_interval = 0.02

        server = FastServer(
            ("127.0.0.1", 0),
            self.hub,
            context,
            {
                self.send_token: hub_http.Grant("send", self.enrollment, self.machine, 1),
                self.dispatcher_token: hub_http.Grant("dispatcher"),
            },
        )
        self.addCleanup(server.server_close)
        worker = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        worker.start()
        self.addCleanup(worker.join)
        self.addCleanup(server.shutdown)

        # While disabled (room for restore), the background task skips and reports why.
        deadline = time.perf_counter() + 5
        while time.perf_counter() < deadline:
            with closing(store.open_readonly(str(self.hub))) as db:
                state = hub_store.status(db, now=NOW)["closing"]
            if state["last_skip_reason"] == "disabled":
                break
            time.sleep(0.01)
        self.assertEqual(state["enabled"], False)
        self.assertEqual(state["last_skip_reason"], "disabled")
        self.assertIsNone(state["last_run_at"])
        with closing(store.open_readonly(str(self.hub))) as db:
            self.assertEqual(count(db), 2)

        # Turn closing back on: the running server closes the expired group on its next tick.
        hub_store.set_closing_enabled(server.writer, True)
        deadline = time.perf_counter() + 5
        while time.perf_counter() < deadline:
            with closing(store.open_readonly(str(self.hub))) as db:
                state = hub_store.status(db, now=NOW)["closing"]
                remaining = count(db)
            if state["last_run_at"] == NOW and remaining == 1:
                break
            time.sleep(0.01)
        self.assertEqual(remaining, 1)
        self.assertEqual(state["enabled"], True)
        self.assertEqual(state["last_run_at"], NOW)
        self.assertIsNone(state["last_skip_reason"])
        with closing(store.open_readonly(str(self.hub))) as db:
            self.assertEqual(hub_scorecard.scorecard(db, TS, TS + 1)["rows"][0], before)

    def test_two_server_runs_at_once_and_concurrent_ingest(self):
        """Overlapping server runs skip the second; concurrent ingest and work remain safe."""
        # Seed 3 expired groups + 1 recent call so the clock check passes.
        # Group A (SESSION): stays expired and closes.
        # Group B (SECOND_SESSION): receives a new recent call during closing -> must stay open.
        # Group C (THIRD_SESSION): receives a new open job during closing -> must stay open.
        self.append(
            call("x:a-old", out=10),
            dict(call("x:b-old", out=20), session=SECOND_SESSION),
            dict(call("x:c-old", out=30), session=THIRD_SESSION),
            dict(call("x:recent", out=1), session=RECENT_SESSION, ts=NOW - 20),
        )
        self.send()
        self.dispatcher.request(
            "/v1/work",
            data=delivery_protocol.encode(
                {
                    "records": [
                        job("ja", sessions=[dict(tool="codex", session=SESSION)]),
                        job("jb", sessions=[dict(tool="codex", session=SECOND_SESSION)]),
                        job("jc", sessions=[dict(tool="codex", session=THIRD_SESSION)]),
                    ]
                }
            ),
            expected=200,
        )
        before_rows = self.dispatcher.request(f"/v1/scorecard?from={TS}&to={TS + 1}")["rows"]

        entered = threading.Event()
        proceed = threading.Event()
        original_close_one = hub_store._close_one
        paused = False

        def hooked_close_one(db, job_ids, session_ids, cutoff, card):
            nonlocal paused
            if not paused:
                paused = True
                entered.set()
                proceed.wait(timeout=5)
            return original_close_one(db, job_ids, session_ids, cutoff, card)

        with patch.object(hub_store, "_close_one", side_effect=hooked_close_one):
            with ThreadPoolExecutor(max_workers=2) as pool:
                first_future = pool.submit(self.server.run_daily_closing)
                self.assertTrue(entered.wait(timeout=5))

                # Two runs at once on the same server: second returns immediately as already_running.
                second_result = self.server.run_daily_closing()
                self.assertEqual(
                    second_result, dict(ran=False, closed=0, skip_reason="already_running")
                )

                # Concurrent ingest via HTTPS while daily closing is paused after its group scan:
                # add a recent call into Group B, an unrelated recent call, and an open job for Group C.
                self.append(
                    dict(call("x:b-new", out=2), session=SECOND_SESSION, ts=NOW - 5),
                    dict(call("x:extra", out=4), session=FOURTH_SESSION, ts=NOW - 5),
                )
                self.send()
                self.dispatcher.request(
                    "/v1/work",
                    data=delivery_protocol.encode(
                        {
                            "records": [
                                job(
                                    "jc-open",
                                    outcome="open",
                                    started_at=NOW - 5,
                                    finished_at=None,
                                    sessions=[dict(tool="codex", session=THIRD_SESSION)],
                                )
                            ]
                        }
                    ),
                    expected=200,
                )
                # Scorecard reads succeed concurrently.
                mid_score = self.dispatcher.request(f"/v1/scorecard?from={TS}&to={TS + 1}")["rows"]
                self.assertEqual(mid_score[0]["jobs"], 3)

                proceed.set()
                first_result = first_future.result(timeout=10)

        self.assertEqual(first_result, dict(ran=True, closed=1, skip_reason=None))
        with closing(store.open_readonly(str(self.hub))) as db:
            settled = {row[0] for row in db.execute("SELECT job_id FROM closed_jobs")}
            self.assertEqual(settled, {hub_fields.opaque_id("ja")})
            # Group A's call was deleted; B's 2 calls, C's 1 call, recent, and extra remain.
            self.assertEqual(count(db), 5)
            report = hub_store.status(db, now=NOW)
            self.assertEqual(report["closing"]["last_run_at"], NOW)
            self.assertIsNone(report["closing"]["last_skip_reason"])
            reasons = {item["held_by"]["reason"] for item in report["held_groups"]}
            self.assertEqual(reasons, {"recent_call", "open_job"})
        # Group A kept its totals, Group B gained the late call (was not closed), Group C kept its call.
        after_rows = self.dispatcher.request(f"/v1/scorecard?from={TS}&to={TS + 1}")["rows"]
        self.assertEqual(after_rows[0]["calls"], before_rows[0]["calls"] + 1)
        self.assertEqual(after_rows[0]["out"], before_rows[0]["out"] + 2)

    def test_shutdown_waits_for_paused_closer_and_records_last_run(self):
        """Server.shutdown returns only after the closer stops, and a partial close records last_run."""
        self.append(
            call("x:shut-a", out=10),
            dict(call("x:shut-b", out=20), session=SECOND_SESSION),
            dict(call("x:shut-recent", out=5), session=RECENT_SESSION, ts=NOW - 30),
        )
        self.send()
        self.dispatcher.request(
            "/v1/work",
            data=delivery_protocol.encode(
                {
                    "records": [
                        job("ja", sessions=[dict(tool="codex", session=SESSION)]),
                        job("jb", sessions=[dict(tool="codex", session=SECOND_SESSION)]),
                    ]
                }
            ),
            expected=200,
        )
        before_rows = self.dispatcher.request(f"/v1/scorecard?from={TS}&to={TS + 1}")["rows"]

        self.server.shutdown()
        self.server.server_close()
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(self.cert, self.key)

        class FastServer(hub_http.Server):
            close_interval = 0.02

        server = FastServer(
            ("127.0.0.1", 0),
            self.hub,
            context,
            {
                self.send_token: hub_http.Grant("send", self.enrollment, self.machine, 1),
                self.dispatcher_token: hub_http.Grant("dispatcher"),
            },
        )
        self.addCleanup(server.server_close)

        entered = threading.Event()
        release = threading.Event()
        original_close_one = hub_store._close_one
        paused = False

        def paused_close_one(db, job_ids, session_ids, cutoff, card):
            nonlocal paused
            if not paused:
                paused = True
                entered.set()
                release.wait(timeout=5)
            return original_close_one(db, job_ids, session_ids, cutoff, card)

        shutdown_done = threading.Event()
        with patch.object(hub_store, "_close_one", side_effect=paused_close_one):
            worker = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
            worker.start()
            self.addCleanup(worker.join)
            self.assertTrue(entered.wait(timeout=5))

            def call_shutdown():
                server.shutdown()
                shutdown_done.set()

            stopper = threading.Thread(target=call_shutdown)
            stopper.start()
            self.addCleanup(stopper.join)
            # shutdown must not return while the closer is still paused mid-group.
            self.assertFalse(shutdown_done.wait(0.2))
            release.set()
            self.assertTrue(shutdown_done.wait(timeout=5))

        closer = server._closing_thread
        self.assertIsNotNone(closer)
        assert closer is not None
        self.assertFalse(closer.is_alive())
        with closing(store.open_readonly(str(self.hub))) as db:
            # First group closed and deleted its call; second expired group and recent call remain.
            self.assertEqual(count(db), 2)
            self.assertEqual(count(db, "closed_jobs"), 1)
            closing_state = hub_store.status(db, now=NOW)["closing"]
            self.assertEqual(closing_state["last_run_at"], NOW)
            self.assertEqual(closing_state["last_closed_groups"], 1)
            self.assertIsNone(closing_state["last_skip_reason"])
            self.assertEqual(hub_scorecard.scorecard(db, TS, TS + 1)["rows"], before_rows)
