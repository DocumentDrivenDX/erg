"""The hub load harness must pace ADR-004's gate and explain its own monitor failures."""

import http.client
import importlib.util
import io
import json
import math
import subprocess
import tempfile
import threading
import time
import unittest
from contextlib import closing, redirect_stderr, redirect_stdout
from pathlib import Path

from erg import hub_prices, hub_store

spec = importlib.util.spec_from_file_location(
    "erg_measure_hub_load", Path(__file__).resolve().parents[1] / "scripts/measure-hub-load.py"
)
harness = importlib.util.module_from_spec(spec)
assert spec.loader is not None
spec.loader.exec_module(harness)


class FakeProcess:
    """A stand-in for subprocess.Popen that reports life or death on demand."""

    def __init__(self, alive):
        self.alive = alive
        self.terminated = False

    def poll(self):
        return None if self.alive else 1

    def terminate(self):
        self.terminated = True


class KilledProcess:
    """A stand-in for a hub the cgroup OOM killer already killed: MemoryMax kills with
    SIGKILL, so the exit status is negative and the process never answers poll again."""

    def __init__(self, returncode=-9):
        self.returncode = returncode
        self.terminated = False

    def poll(self):
        return self.returncode

    def terminate(self):
        self.terminated = True

    def wait(self, timeout=None):
        return self.returncode


class GateProfile(unittest.TestCase):
    def test_default_profile_matches_the_adr_004_gate(self):
        profile = harness.Workload()
        self.assertEqual(profile.calls, 9_000_000)
        self.assertEqual(profile.jobs, 20_000)
        self.assertEqual(profile.selected, 5_000)
        self.assertEqual(profile.seconds, 1800)
        self.assertEqual(profile.senders, 10)
        self.assertEqual(profile.rate, 100)
        self.assertEqual(profile.score_interval, 10)
        self.assertEqual(profile.pairs_per_minute, 10)
        self.assertTrue(profile.backup)
        self.assertEqual(harness.sender_batches(profile), [500] * 8 + [50, 50])

    def test_offered_calls_are_paced_at_the_gate_rate(self):
        profile = harness.Workload()
        sizes = harness.sender_batches(profile)
        offered = 0.0
        for number, size in enumerate(sizes):
            interval = harness.sender_interval(profile, number)
            self.assertGreater(interval, 0)
            offered += size / interval
        self.assertAlmostEqual(offered, profile.rate)
        self.assertEqual(offered, 100)

    def test_unpaced_profiles_offer_no_fixed_rate(self):
        profile = harness.Workload(rate=0)
        for number in range(profile.senders):
            self.assertEqual(harness.sender_interval(profile, number), 0.0)

    def test_speed_check_keeps_eight_uniform_senders(self):
        for profile in harness.SPEED_CHECK:
            self.assertEqual(profile.senders, 8)
            self.assertEqual(profile.small_senders, 0)
            self.assertEqual(harness.sender_batches(profile), [50] * 8)
            self.assertGreater(profile.rate, 0)


class ResourceMonitor(unittest.TestCase):
    def setUp(self):
        self.saved = (harness.free_space, harness.disk_sample, harness.resources)
        harness.free_space = lambda directory: 80_000_000_000
        harness.disk_sample = lambda directory, shared=False: (0, 80_000_000_000)
        self.samples = []
        self.stop = threading.Event()

    def tearDown(self):
        harness.free_space, harness.disk_sample, harness.resources = self.saved

    def monitor(self, process, seconds=2.0):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            return harness.monitor(
                directory,
                directory,
                False,
                process,
                4242,
                time.monotonic() + seconds,
                self.stop,
                self.samples,
            )

    def test_transient_probe_failures_are_retried_not_fatal(self):
        calls = []

        def flaky(directory, pid):
            calls.append(pid)
            if len(calls) <= 2:
                raise OSError(35, "temporary resource busy")
            return dict(
                rss=1,
                hwm=1,
                cgroup_memory=1,
                wal=0,
                cpu_usec=0,
                at=time.monotonic(),
                write_bytes=0,
                backup_started=False,
            )

        harness.resources = flaky
        _disk, _free, reason = self.monitor(FakeProcess(True))
        self.assertIsNone(reason)
        self.assertFalse(self.stop.is_set())
        # The two failed probes did not end the run: later probes kept sampling.
        self.assertEqual(len(calls), 2 + len(self.samples))
        self.assertGreaterEqual(len(self.samples), 1)

    def test_repeated_probe_failures_abort_with_the_real_exception(self):
        def broken(directory, pid):
            raise ValueError("probe boom")

        harness.resources = broken
        process = FakeProcess(True)
        _disk, _free, reason = self.monitor(process, seconds=5.0)
        self.assertIsNotNone(reason)
        self.assertTrue(reason.startswith("resource monitor failed"))
        self.assertIn("ValueError: probe boom", reason)
        self.assertTrue(self.stop.is_set())
        self.assertTrue(process.terminated)

    def test_a_dead_hub_is_reported_apart_from_a_probe_failure(self):
        def dead(directory, pid):
            raise FileNotFoundError(2, "no such file", "/proc/4242/status")

        harness.resources = dead
        process = FakeProcess(False)
        _disk, _free, reason = self.monitor(process, seconds=5.0)
        self.assertIsNotNone(reason)
        self.assertTrue(reason.startswith("hub exited during load"))
        self.assertIn("FileNotFoundError", reason)
        self.assertTrue(self.stop.is_set())
        self.assertFalse(process.terminated)


class BackupFailureReporting(unittest.TestCase):
    def test_backup_survives_a_shared_tree_walk_timeout(self):
        # The gate's disk tripwire lives in the monitor; a slow shared-tree walk must not
        # end the copy itself.
        saved = (harness.free_space, harness.disk_sample)
        harness.free_space = lambda directory: 80_000_000_000

        def slow_walk(directory, shared=False):
            raise subprocess.TimeoutExpired("btrfs", 5)

        harness.disk_sample = slow_walk
        try:
            with tempfile.TemporaryDirectory() as temp:
                directory = Path(temp)
                card = hub_prices.load()
                hub_store.initialize(directory / "hub.db", card)
                with closing(hub_store.connect(directory / "hub.db")) as db:
                    computer = db.execute(
                        "INSERT INTO computers(machine,generation,delivered_through) VALUES(?,1,?)",
                        (harness.SEED_MACHINE, 10_000),
                    ).lastrowid
                    with db:
                        harness.seed_usage(
                            db,
                            computer,
                            card,
                            (harness.call(number, 0) for number in range(1, 10_001)),
                            1,
                        )
                finished = directory / "backup.json"
                harness.backup(directory, finished, threading.Event(), directory, False)
                result = json.loads(finished.read_text())
                self.assertTrue(result["ok"])
                self.assertTrue(Path(result["path"]).is_file())
                self.assertEqual(Path(result["backup_dir"]), directory / "backups")
                self.assertTrue(harness._backup_started(directory))
        finally:
            harness.free_space, harness.disk_sample = saved

    def test_a_failed_backup_keeps_its_message_and_traceback(self):
        saved = harness.free_space
        harness.free_space = lambda directory: 80_000_000_000
        try:
            with tempfile.TemporaryDirectory() as temp:
                directory = Path(temp)
                finished = directory / "backup.json"
                captured = io.StringIO()
                with redirect_stderr(captured):
                    harness.backup(directory, finished, threading.Event(), directory, False)
                result = json.loads(finished.read_text())
                self.assertFalse(result["ok"])
                self.assertEqual(result["error"], "RuntimeError")
                self.assertIn("hub database file does not exist", result["message"])
                self.assertIn("Traceback (most recent call last)", result["traceback"])
                # The same detail reaches the server log, not just the report.
                self.assertIn("RuntimeError", captured.getvalue())
        finally:
            harness.free_space = saved

    def test_interrupted_backup_reports_failure_and_overrun_status(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            finished = directory / "backup.json"
            stop = threading.Event()
            stop.set()
            serving = threading.Event()
            serving.set()
            with redirect_stderr(io.StringIO()):
                harness.backup(directory, finished, stop, directory, False, serving)
            result = json.loads(finished.read_text())
            self.assertFalse(result["ok"])
            self.assertEqual(result["error"], "RuntimeError")
            self.assertIn("interrupted", result["message"])
            self.assertTrue(result["overrun"])


class GracefulShutdown(unittest.TestCase):
    def test_shutdown_waits_for_an_in_flight_backup(self):
        stop = threading.Event()
        copied = threading.Event()

        def copy():
            # Like backup()'s progress tick: a set stop aborts the copy mid-way.
            for _ in range(200):
                if stop.is_set():
                    return
                time.sleep(0.01)
            copied.set()

        timer = threading.Timer(0.05, copy)
        timer.start()
        time.sleep(0.3)  # The run ends while this copy is still going.
        harness.finish_backups(timer, stop, grace=10)
        self.assertTrue(copied.is_set())
        self.assertTrue(stop.is_set())
        self.assertFalse(timer.is_alive())


class DailyClosingGateStep(unittest.TestCase):
    def setUp(self):
        # The unit ledger lives on a small volume; only the deletion mechanics matter here.
        self.saved = (harness.free_space, harness.disk_sample)
        harness.free_space = lambda directory: 80_000_000_000
        harness.disk_sample = lambda directory, shared=False: (0, 80_000_000_000)

    def tearDown(self):
        harness.free_space, harness.disk_sample = self.saved

    def test_old_seed_data_is_expired_and_closing_deletes_at_least_thirty_thousand(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            profile = harness.Workload(
                calls=200,
                jobs=4,
                selected=1,
                seconds=1,
                senders=1,
                batch=10,
                pairs_per_minute=0,
                score_interval=1,
                rate=0,
                backup=False,
                small_senders=0,
            )
            stats = harness.seed_bulk(directory, profile)
            self.assertGreaterEqual(stats["old"], harness.GATE_MIN_DELETED)
            card = hub_prices.load()
            with closing(hub_store.connect(directory / "hub.db")) as db:
                before = db.execute("SELECT count(*) FROM calls").fetchone()[0]
                hub_store.close_expired(db, int(time.time()), card)
                after = db.execute("SELECT count(*) FROM calls").fetchone()[0]
                late = db.execute("SELECT calls FROM late_calls WHERE id=1").fetchone()
            deleted = before - after
            self.assertGreaterEqual(deleted, harness.GATE_MIN_DELETED)
            # Unclaimed calls leave through late-call accounting, not silently.
            self.assertEqual(late[0], deleted)
            totals = harness.totals(directory, profile, 0, 0, deleted)
            self.assertTrue(totals["exact"])

    def test_expired_count_ignores_arrivals_while_closing_scans(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            profile = harness.Workload(
                calls=200,
                jobs=4,
                selected=1,
                seconds=1,
                senders=1,
                batch=10,
                pairs_per_minute=0,
                score_interval=1,
                rate=0,
                backup=False,
                small_senders=0,
            )
            stats = harness.seed_bulk(directory, profile)
            self.assertGreaterEqual(stats["old"], harness.GATE_MIN_DELETED)
            card = hub_prices.load()
            # Live senders keep inserting while the closing scans; their arrivals are fresh
            # and must never enter the deletion count.
            cutoff = int(time.time()) - hub_store.RETENTION_SECONDS
            with closing(hub_store.connect(directory / "hub.db")) as db:
                computer = db.execute("SELECT id FROM computers LIMIT 1").fetchone()[0]
                expired = harness.expired_count(directory / "hub.db", cutoff)
                self.assertGreaterEqual(expired, harness.GATE_MIN_DELETED)
                with db:
                    harness.seed_usage(
                        db,
                        computer,
                        card,
                        (
                            dict(harness.call(number, 7), ts=int(time.time()))
                            for number in range(profile.calls + 1, profile.calls + 501)
                        ),
                        profile.calls + stats["old"] + 1,
                    )
                self.assertEqual(harness.expired_count(directory / "hub.db", cutoff), expired)


class FakeClosing:
    """A stand-in for the server whose daily closing answers on demand."""

    def __init__(self, outcome=None, error=None):
        self.outcome = outcome
        self.error = error

    def run_daily_closing(self):
        if self.error is not None:
            raise self.error
        return self.outcome


class ClosingPassReport(unittest.TestCase):
    def report(self, closing, load_over=None):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            hub_store.initialize(directory / "hub.db")
            captured = io.StringIO()
            with redirect_stderr(captured), redirect_stdout(io.StringIO()):
                harness.closing_pass(closing, directory, load_over or threading.Event())
            return json.loads((directory / "closing.json").read_text()), captured.getvalue()

    def test_a_during_load_pass_reports_its_deletion_count(self):
        report, log = self.report(FakeClosing({"ran": True, "closed": 7, "skip_reason": None}))
        self.assertEqual(
            report,
            dict(ran=True, closed=7, skip_reason=None, ok=True, deleted=0, overrun=False),
        )
        self.assertIn("daily closing:", log)

    def test_a_late_pass_is_recorded_as_an_overrun(self):
        load_over = threading.Event()
        load_over.set()
        report, _ = self.report(
            FakeClosing({"ran": True, "closed": 7, "skip_reason": None}), load_over
        )
        self.assertTrue(report["overrun"])

    def test_an_interrupted_outcome_travels_to_the_gate(self):
        report, _ = self.report(FakeClosing({"ran": False, "closed": 0, "skip_reason": "stopped"}))
        self.assertEqual(report["skip_reason"], "stopped")
        self.assertIsNotNone(harness.gate_stop(report, None))

    def test_a_failed_closing_keeps_its_message_and_traceback(self):
        report, log = self.report(FakeClosing(error=OSError("boom")))
        self.assertFalse(report["ok"])
        self.assertEqual(report["error"], "OSError")
        self.assertEqual(report["message"], "boom")
        self.assertIn("Traceback (most recent call last)", report["traceback"])
        self.assertIn("daily closing failed", log)


class FakeBatchClient:
    """Answers batch submits like the hub, optionally failing attempts with a 503."""

    def __init__(self, size, failures=0, delay=0.0, stop=None, stop_after=None, always_fail=False):
        self.size = size
        self.failures = failures
        self.delay = delay
        self.stop = stop
        self.stop_after = stop_after
        self.always_fail = always_fail
        self.attempts = 0
        self.accepted = 0

    def submit(self, raw, digest, *, sent_at=None, version=None):
        self.attempts += 1
        if self.always_fail or self.failures > 0:
            if self.failures > 0:
                self.failures -= 1
            time.sleep(self.delay)
            raise http.client.HTTPException("simulated 503")
        time.sleep(self.delay)
        sequences = list(range(self.accepted * self.size + 1, (self.accepted + 1) * self.size + 1))
        self.accepted += 1
        if self.stop is not None and self.accepted >= (self.stop_after or 0):
            self.stop.set()
        return {"batch_sha256": digest, "accepted_delivery_seqs": sequences}


class BatchTiming(unittest.TestCase):
    """ADR-004 lets a batch get a 503 and be resent: the gate's batch tail must time
    each batch from its first send until it is accepted, retries included, while the
    per-attempt figures stay recorded."""

    def profile(self):
        return harness.Workload(
            calls=1000,
            jobs=4,
            selected=1,
            seconds=5,
            senders=1,
            batch=10,
            pairs_per_minute=0,
            score_interval=1,
            rate=0,
            backup=False,
            small_senders=0,
        )

    def enrollment(self):
        return dict(
            enrollment_id="enrollment",
            installation_id="installation",
            destination_generation="1",
        )

    def test_a_retried_batch_is_timed_from_first_send_to_acceptance(self):
        profile = self.profile()
        stop = threading.Event()
        client = FakeBatchClient(profile.batch, failures=1, delay=0.05, stop=stop, stop_after=3)
        samples, batch_times, offered, acknowledged = harness.usage(
            client, self.enrollment(), profile, 0, time.monotonic() + 10, stop
        )
        self.assertEqual(len(samples), 4)  # three batches plus one resent 503
        self.assertEqual(len(batch_times), 3)
        self.assertTrue(all(math.isfinite(value) for value in batch_times))
        # The resent batch spans its failed attempt and the wait before the resend.
        self.assertGreater(batch_times[0], max(batch_times[1:]))
        summary = harness.batch_summary(samples, batch_times, 0.99)
        # One attempt in four failed, yet the batch tail still ranks: the old code
        # returned None here and failed a compliant run.
        self.assertIsNotNone(summary["percentile"])
        self.assertAlmostEqual(summary["percentile"], max(batch_times), places=5)
        self.assertEqual(summary["attempts"], 4)
        self.assertEqual(sum(summary["failures"].values()), 1)
        # Retries re-offer the same batch, so offered counts each batch once.
        self.assertEqual(offered, 30)
        self.assertEqual(acknowledged, 30)

    def test_a_batch_never_accepted_counts_as_over_the_limit(self):
        profile = self.profile()
        client = FakeBatchClient(profile.batch, always_fail=True)
        _samples, batch_times, offered, acknowledged = harness.usage(
            client, self.enrollment(), profile, 0, time.monotonic() + 0.3, threading.Event()
        )
        self.assertGreaterEqual(len(batch_times), 1)
        self.assertTrue(math.isinf(batch_times[-1]))
        self.assertEqual(offered, profile.batch)
        self.assertEqual(acknowledged, 0)
        tail = harness.tail_percentile(batch_times, 0.99)
        self.assertGreaterEqual(tail, harness.GATE_BATCH_SECONDS)

    def test_unaccepted_batch_tail_emits_valid_json_and_fails_gate(self):
        profile = self.profile()
        client = FakeBatchClient(profile.batch, always_fail=True)
        samples, batch_times, offered, _acknowledged = harness.usage(
            client, self.enrollment(), profile, 0, time.monotonic() + 0.3, threading.Event()
        )
        summary = harness.batch_summary(samples, batch_times, 0.99)
        self.assertIsNone(summary["percentile"])
        self.assertTrue(summary["unaccepted_tail"])
        self.assertEqual(summary["unaccepted_batches"], len(batch_times))
        report = dict(
            totals={"exact": True},
            exact_scorecards=True,
            scorecards=dict(failures={}, percentile=0.3),
            work=dict(failures={}, percentile=0.4),
            acknowledged=offered,
            offered=offered,
            runtime=offered / harness.GATE_OFFERED_RATE,
            batches=summary,
            hwm=200_000_000,
            memory=400_000_000,
            wal=500_000_000,
        )
        encoded = json.dumps(dict(run=1, mode="adr", rate=100, **report), allow_nan=False)
        parsed = json.loads(encoded)
        self.assertIsNone(parsed["batches"]["percentile"])
        self.assertTrue(parsed["batches"]["unaccepted_tail"])
        verdict = harness.run_gate(report)
        self.assertIsNotNone(verdict)
        self.assertIn("unaccepted", verdict)

    def test_an_attempted_batch_stopped_before_send_counts_as_offered_and_unaccepted(self):
        profile = self.profile()
        stop = threading.Event()
        client = FakeBatchClient(profile.batch)
        saved_batch = harness.wire.batch

        def stop_during_prepare(*args, **kwargs):
            stop.set()
            return saved_batch(*args, **kwargs)

        harness.wire.batch = stop_during_prepare
        try:
            samples, batch_times, offered, acknowledged = harness.usage(
                client, self.enrollment(), profile, 0, time.monotonic() + 5, stop
            )
        finally:
            harness.wire.batch = saved_batch

        self.assertEqual(samples, [])
        self.assertEqual(offered, profile.batch)
        self.assertEqual(acknowledged, 0)
        self.assertEqual(len(batch_times), 1)
        self.assertTrue(math.isinf(batch_times[0]))


class GateVerdict(unittest.TestCase):
    def held(self):
        return dict(ran=True, closed=9, skip_reason=None, ok=True, deleted=harness.GATE_MIN_DELETED)

    def test_an_interrupted_closing_fails_even_with_enough_deleted(self):
        stopped = dict(self.held(), ran=False, skip_reason="stopped")
        self.assertIn("interrupted", harness.gate_stop(stopped, {"ok": True}))
        partial = dict(stopped, deleted=harness.GATE_MIN_DELETED - 1)
        self.assertIn("interrupted", harness.gate_stop(partial, None))

    def test_a_closing_or_backup_outliving_the_load_fails(self):
        self.assertIsNone(harness.gate_stop(self.held(), {"ok": True, "overrun": False}))
        late = dict(self.held(), overrun=True)
        self.assertIn("after the load ended", harness.gate_stop(late, None))
        self.assertIn(
            "backup finished", harness.gate_stop(self.held(), {"ok": True, "overrun": True})
        )

    def test_too_few_deleted_still_fails(self):
        short = dict(self.held(), deleted=harness.GATE_MIN_DELETED - 1)
        self.assertIn("fewer than", harness.gate_stop(short, None))
        self.assertIn("fewer than", harness.gate_stop(None, {"ok": True}))

    def test_a_missing_backup_report_fails_the_gate(self):
        # A backup that never wrote its report must not pass on silence alone.
        self.assertIn("backup", harness.gate_stop(self.held(), None))
        self.assertIn("backup", harness.gate_stop(self.held(), {}))

    def test_a_failed_backup_fails_even_when_it_finished_in_time(self):
        failed = {
            "ok": False,
            "error": "sqlite3.Error",
            "message": "disk I/O error",
            "overrun": False,
        }
        verdict = harness.gate_stop(self.held(), failed)
        self.assertIn("failed its check", verdict)
        self.assertIn("disk I/O error", verdict)


class RunVerdict(unittest.TestCase):
    """The run-level ADR-004 checks: exact totals, matched scorecards, answered requests,
    every offered call accepted, the latency tails, memory and the journal."""

    def result(self, **overrides):
        base = dict(
            totals={"exact": True},
            exact_scorecards=True,
            scorecards=dict(failures={}, percentile=0.3),
            work=dict(failures={}, percentile=0.4),
            acknowledged=180_000,
            offered=180_000,
            runtime=1800.0,
            batches=dict(percentile=1.5),
            hwm=200_000_000,
            memory=400_000_000,
            wal=500_000_000,
        )
        base.update(overrides)
        return base

    def test_a_clean_run_passes_the_gate(self):
        self.assertIsNone(harness.run_gate(self.result()))

    def test_inexact_totals_fail_the_run(self):
        verdict = harness.run_gate(self.result(totals={"exact": False}))
        self.assertIn("not exact", verdict)

    def test_unmatched_scorecard_answers_fail_the_run(self):
        verdict = harness.run_gate(self.result(exact_scorecards=False))
        self.assertIn("scorecard", verdict)

    def test_unanswered_scorecards_or_work_requests_fail_the_run(self):
        scorecards = harness.run_gate(self.result(scorecards=dict(failures={"http_503": 2})))
        self.assertIn("scorecards", scorecards)
        self.assertIn("2", scorecards)
        work = harness.run_gate(self.result(work=dict(failures={"ConnectionError": 1})))
        self.assertIn("work", work)

    def test_unaccepted_offered_calls_fail_the_run(self):
        # 899 of 180,000 offered calls went unaccepted: 99.5 calls a second rounds to
        # the offered 100, so only counting offered against accepted catches this.
        verdict = harness.run_gate(self.result(acknowledged=179_101))
        self.assertIn("899", verdict)
        self.assertIn("offered", verdict)
        short = harness.run_gate(self.result(acknowledged=176_400))
        self.assertIn("3,600", short)

    def test_every_offered_call_accepted_passes_the_run(self):
        # All 180,000 offered calls acknowledged: the gate counts, it does not round.
        passed = harness.run_gate(self.result(acknowledged=180_000, offered=180_000))
        self.assertIsNone(passed)

    def test_below_gate_rate_fails_even_when_all_offered_calls_are_accepted(self):
        verdict = harness.run_gate(self.result(acknowledged=90_000, offered=90_000, runtime=1800.0))
        self.assertIsNotNone(verdict)
        self.assertIn("50", verdict)
        self.assertIn(str(harness.GATE_OFFERED_RATE), verdict)

    def test_missing_acceptance_figures_fail_the_run(self):
        for missing in (
            {"acknowledged": None},
            {"offered": None},
            {"runtime": None},
            {"runtime": 0},
        ):
            verdict = harness.run_gate(self.result(**missing))
            self.assertIn("did not record", verdict)

    def test_a_slow_batch_tail_fails_the_run(self):
        for slowest in (harness.GATE_BATCH_SECONDS, harness.GATE_BATCH_SECONDS + 0.1):
            verdict = harness.run_gate(self.result(batches=dict(percentile=slowest)))
            self.assertIn("batches", verdict)
            self.assertIn("not under", verdict)
        self.assertIsNone(
            harness.run_gate(self.result(batches=dict(percentile=harness.GATE_BATCH_SECONDS - 0.1)))
        )

    def test_a_slow_scorecard_or_work_tail_fails_the_run(self):
        scorecards = harness.run_gate(
            self.result(scorecards=dict(failures={}, percentile=harness.GATE_REQUEST_SECONDS))
        )
        self.assertIn("scorecards", scorecards)
        work = harness.run_gate(
            self.result(work=dict(failures={}, percentile=harness.GATE_REQUEST_SECONDS + 0.5))
        )
        self.assertIn("work", work)

    def test_a_missing_latency_figure_fails_the_run(self):
        # series_summary leaves the percentile None when too few calls succeeded to rank.
        for field in ("batches", "scorecards", "work"):
            summary = dict(failures={}, percentile=None)
            verdict = harness.run_gate(self.result(**{field: summary}))
            self.assertIn(field, verdict)
            self.assertIn("did not record", verdict)

    def test_memory_at_or_over_the_limit_fails_the_run(self):
        # The cap is on program memory, so the gate reads the peak resident set (VmHWM),
        # which cannot miss a spike the way sampled VmRSS can.
        for memory in (harness.MEMORY_LIMIT, harness.MEMORY_LIMIT + 1):
            verdict = harness.run_gate(self.result(hwm=memory))
            self.assertIn("memory", verdict)
            self.assertIn("not under", verdict)

    def test_the_cgroup_peak_is_recorded_but_never_gated(self):
        # Page cache fills to MemoryMax in every run, so a run at the cap on the cgroup
        # peak with a modest peak resident set still passes; the peak is evidence only.
        passed = harness.run_gate(self.result(hwm=195_000_000, memory=harness.MEMORY_LIMIT + 1))
        self.assertIsNone(passed)

    def test_journal_at_or_over_the_limit_fails_the_run(self):
        for wal in (harness.GATE_WAL_BYTES, harness.GATE_WAL_BYTES + 1):
            verdict = harness.run_gate(self.result(wal=wal))
            self.assertIn("journal", verdict)
            self.assertIn("not under", verdict)

    def test_missing_resource_figures_fail_the_run(self):
        for missing in ({"hwm": None}, {"wal": None}):
            verdict = harness.run_gate(self.result(**missing))
            self.assertIn("did not record", verdict)


class KilledHubExitStatus(unittest.TestCase):
    """A hub the memory cap kills must end the series non-zero, in adr mode too."""

    def test_a_memory_killed_hub_ends_the_series_non_zero(self):
        killed = KilledProcess()
        saved = (
            harness.free_space,
            harness.subprocess.run,
            harness.subprocess.Popen,
            harness.disk_sample,
            harness.fixture,
            harness.wait_for_other_tests,
            harness.host_sample,
            harness.mixed,
            harness.totals,
        )

        def fake_run(command, stdout=None, text=False, **kwargs):
            if command[0] == "cp":
                Path(command[-1]).write_bytes(b"template stand-in")
            else:
                Path(command[-1], "hub.db").write_bytes(b"seed stand-in")
            return subprocess.CompletedProcess(command, 0, stdout="")

        def passing_mixed(directory, profile, settings, process, shared):
            # A closing and backup that passed every gate check, so only the killed hub
            # can fail the run.
            (directory / "closing.json").write_text(
                json.dumps(
                    dict(
                        ran=True,
                        closed=9,
                        skip_reason=None,
                        ok=True,
                        deleted=harness.GATE_MIN_DELETED,
                        overrun=False,
                    )
                )
            )
            (directory / "backup.json").write_text(json.dumps(dict(ok=True, overrun=False)))
            return dict(
                runtime=1800.0,
                acknowledged=180_000,
                offered=180_000,
                work_accepted=0,
                exact_scorecards=True,
                scorecards=dict(failures={}, percentile=0.3),
                work=dict(failures={}, percentile=0.4),
                batches=dict(percentile=1.5),
                rss=200_000_000,
                hwm=200_000_000,
                memory=harness.MEMORY_LIMIT + 1,
                wal=500_000_000,
                stop=None,
            )

        harness.free_space = lambda directory: 80_000_000_000
        harness.subprocess.run = fake_run
        harness.subprocess.Popen = lambda *args, **kwargs: killed
        harness.disk_sample = lambda directory, shared=False: (0, 80_000_000_000)
        harness.fixture = lambda directory, profile: dict(senders=[])
        harness.wait_for_other_tests = lambda scratch: None
        harness.host_sample = lambda: dict(load=(0.0, 0.0, 0.0), available_memory=0)
        harness.mixed = passing_mixed
        harness.totals = lambda directory, profile, acknowledged, work, deleted=0: dict(
            calls=0, exact=True
        )
        try:
            with tempfile.TemporaryDirectory() as temp:
                captured = io.StringIO()
                with redirect_stdout(captured), redirect_stderr(io.StringIO()):
                    with self.assertRaises(SystemExit) as caught:
                        harness.run_series(Path(temp), [harness.Workload()], "adr")
                self.assertEqual(caught.exception.code, 1)
                # The killed hub's negative exit status is what stopped the run: the gate
                # itself was clean, so only the exit status could have ended it.
                self.assertIn('"hub_exit": -9', captured.getvalue())
                self.assertIn("hub exited", captured.getvalue())
        finally:
            (
                harness.free_space,
                harness.subprocess.run,
                harness.subprocess.Popen,
                harness.disk_sample,
                harness.fixture,
                harness.wait_for_other_tests,
                harness.host_sample,
                harness.mixed,
                harness.totals,
            ) = saved


class SeriesExitStatus(unittest.TestCase):
    def series(self, scratch, stop):
        saved = (harness.free_space, harness.subprocess.run, harness.run)
        harness.free_space = lambda directory: 80_000_000_000

        def fake_seed(command, stdout=None, text=False, **kwargs):
            Path(command[-1], "hub.db").write_bytes(b"seed stand-in")
            return subprocess.CompletedProcess(command, 0, stdout="")

        harness.subprocess.run = fake_seed
        harness.run = lambda directory, profile, template, gate: dict(
            stop=stop, acknowledged=0, work_accepted=0
        )
        try:
            with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                harness.run_series(scratch, [harness.Workload(seconds=1)], "adr")
        finally:
            harness.free_space, harness.subprocess.run, harness.run = saved

    def test_any_failed_check_ends_the_series_non_zero(self):
        with tempfile.TemporaryDirectory() as temp:
            scratch = Path(temp)
            failures = (
                f"daily closing deleted 12,000 calls, fewer than {harness.GATE_MIN_DELETED:,}",
                "daily closing was interrupted before the load ended",
                "backup finished after the load ended",
                "the backup never finished; no backup report exists",
                "backup failed its check: disk I/O error",
                "totals were not exact after the load",
                "the scorecard answers did not match the expected totals",
                "1 scorecard requests went unanswered",
                "resource monitor failed: probe boom",
                "hub exited",
            )
            for stop in failures:
                with self.subTest(stop=stop):
                    with self.assertRaises(SystemExit) as caught:
                        self.series(scratch, stop)
                    self.assertEqual(caught.exception.code, 1)

    def test_a_clean_series_exits_zero(self):
        with tempfile.TemporaryDirectory() as temp:
            self.series(Path(temp), None)


if __name__ == "__main__":
    unittest.main()
