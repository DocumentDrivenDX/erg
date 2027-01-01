import io
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from erg import collect

COLLECTING = (
    "collect_claude",
    "collect_codex",
    "collect_copilot",
    "collect_opencode",
    "collect_pi",
    "collect_git",
    "collect_istat",
    "take_sample",
    "sampler_install",
    "machine_name",
)


class CollectorCommandLine(unittest.TestCase):
    def setUp(self):
        for name in COLLECTING:
            guard = patch.object(collect, name, side_effect=AssertionError(name + " ran"))
            guard.start()
            self.addCleanup(guard.stop)

    def test_help_prints_usage_and_collects_nothing(self):
        for argv in (["--help"], ["-h"], ["collect", "--help"], ["sample", "--loop", "1", "-h"]):
            with self.subTest(argv=argv), redirect_stdout(io.StringIO()) as out:
                with self.assertRaises(SystemExit) as stop:
                    collect.main(argv)
            self.assertEqual(stop.exception.code, 0)
            for command in ("collect", "sample", "sampler-install"):
                self.assertIn("collect.py " + command, out.getvalue())

    def test_unknown_command_or_flag_exits_with_usage_and_collects_nothing(self):
        for argv in (
            ["colect"],
            [""],
            ["--version"],
            ["-v"],
            ["--hlep"],
            ["--days", "1", "--verbose"],
            ["collect", "--hlep"],
            ["collect", "--roots", "~/Projects", "-x"],
            ["sample", "--forever"],
            ["native-usage", "--since", "0", "--all"],
        ):
            with self.subTest(argv=argv), redirect_stderr(io.StringIO()) as err:
                with self.assertRaises(SystemExit) as stop:
                    collect.main(argv)
            self.assertEqual(stop.exception.code, 2)
            self.assertIn("collect.py collect [--days N]", err.getvalue())

    def test_known_flags_and_flag_values_pass_to_collection(self):
        for argv in (
            ["collect", "--days", "1", "--no-git", "--no-metrics", "--offline"],
            ["collect", "--roots", "-odd-root", "--emails", "a@example.test"],
            ["--days", "1", "--perf-since", "0", "--retained", "--retained-database", "x.db"],
            ["native-usage", "--since", "-5", "--offline"],
        ):
            with self.subTest(argv=argv), self.assertRaisesRegex(AssertionError, "machine_name"):
                collect.main(argv)


class LoneCollectorFile(unittest.TestCase):
    def test_lone_copy_answers_help_without_touching_state(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            script = root / "collect.py"
            shutil.copy(collect.__file__, script)
            env = dict(os.environ, HOME=str(root / "home"), ERG_STATE_DIR=str(root / "state"))
            done = subprocess.run(
                [sys.executable, "-I", "-B", str(script), "--help"],
                cwd=temp,
                env=env,
                capture_output=True,
                text=True,
                timeout=30,
            )
            self.assertEqual(done.returncode, 0, done.stderr)
            self.assertIn("collect.py collect [--days N]", done.stdout)
            self.assertNotIn('"t":', done.stdout)
            self.assertFalse((root / "state").exists())

            for word in ("help", "--version", "-v", "--hlep"):
                bad = subprocess.run(
                    [sys.executable, "-I", "-B", str(script), word],
                    cwd=temp,
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=30,
                )
                self.assertEqual(bad.returncode, 2, word)
                self.assertEqual(bad.stdout, "", word)
                self.assertFalse((root / "state").exists(), word)


if __name__ == "__main__":
    unittest.main()
