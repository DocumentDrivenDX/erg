"""The hub load harness must pace ADR-004's gate and explain its own monitor failures."""

import importlib.util
import io
import json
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
        finally:
            harness.free_space, harness.disk_sample = saved

    def test_a_failed_backup_keeps_its_message_and_traceback(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            finished = directory / "backup.json"
            captured = io.StringIO()
            with redirect_stderr(captured):
                harness.backup(directory, finished, threading.Event(), directory, False)
            result = json.loads(finished.read_text())
            self.assertFalse(result["ok"])
            self.assertEqual(result["error"], "OperationalError")
            self.assertIn("unable to open database file", result["message"])
            self.assertIn("Traceback (most recent call last)", result["traceback"])
            # The same detail reaches the server log, not just the report.
            self.assertIn("OperationalError", captured.getvalue())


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
    the accepted-call rate, the latency tails, memory and the journal."""

    def result(self, **overrides):
        base = dict(
            totals={"exact": True},
            exact_scorecards=True,
            scorecards=dict(failures={}, percentile=0.3),
            work=dict(failures={}, percentile=0.4),
            acknowledged=180_000,
            runtime=1800.0,
            batches=dict(percentile=1.5),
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

    def test_accepted_calls_below_the_offered_rate_fail_the_run(self):
        # 98 of the offered 100 a second: whole calls were not accepted.
        verdict = harness.run_gate(self.result(acknowledged=176_400))
        self.assertIn("98", verdict)
        self.assertIn("offered", verdict)

    def test_a_rate_rounding_to_the_offer_counts_as_all_accepted(self):
        # 99.9 of 100 with every offered call acknowledged still passes the gate.
        passed = harness.run_gate(self.result(acknowledged=179_820))
        self.assertIsNone(passed)

    def test_missing_acceptance_figures_fail_the_run(self):
        for missing in ({"acknowledged": None}, {"runtime": None}, {"runtime": 0}):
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
        for memory in (harness.MEMORY_LIMIT, harness.MEMORY_LIMIT + 1):
            verdict = harness.run_gate(self.result(memory=memory))
            self.assertIn("memory", verdict)
            self.assertIn("not under", verdict)

    def test_journal_at_or_over_the_limit_fails_the_run(self):
        for wal in (harness.GATE_WAL_BYTES, harness.GATE_WAL_BYTES + 1):
            verdict = harness.run_gate(self.result(wal=wal))
            self.assertIn("journal", verdict)
            self.assertIn("not under", verdict)

    def test_missing_resource_figures_fail_the_run(self):
        for missing in ({"memory": None}, {"wal": None}):
            verdict = harness.run_gate(self.result(**missing))
            self.assertIn("did not record", verdict)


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
