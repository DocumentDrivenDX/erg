"""The hub load harness must pace ADR-004's gate and explain its own monitor failures."""

import importlib.util
import tempfile
import threading
import time
import unittest
from pathlib import Path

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


if __name__ == "__main__":
    unittest.main()
