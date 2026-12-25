"""The default collect path must work from a lone copy of erg/collect.py."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

COLLECT = Path(__file__).resolve().parent.parent / "erg" / "collect.py"
STAMP = "2026-01-02T03:04:05.000Z"
# Every variable collect.py reads that could point outside the temporary home.
FOREIGN_ENV = (
    "CLAUDE_CONFIG_DIR",
    "CODEX_HOME",
    "ERG_DISCOVERY_FILE",
    "HARNESS_CLAUDE_NATIVE_BRIDGE_DIR",
    "OMNIGENT_DATA_DIR",
    "PI_CODING_AGENT_DIR",
    "PI_CODING_AGENT_SESSION_DIR",
    "XDG_DATA_HOME",
)


def write_lines(path, records):
    path.parent.mkdir(parents=True)
    path.write_text("".join(json.dumps(r) + "\n" for r in records))


class LoneCollectorTest(unittest.TestCase):
    def test_default_collect_runs_from_a_lone_copy(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "bin").mkdir()
            shutil.copy(COLLECT, root / "bin" / "collect.py")
            self.assertEqual(sorted(p.name for p in (root / "bin").iterdir()), ["collect.py"])
            home = root / "home"
            write_lines(
                home / ".claude" / "projects" / "-code-proj" / "claude-sess.jsonl",
                [
                    dict(
                        type="user",
                        timestamp=STAMP,
                        cwd="/code/proj",
                        sessionId="claude-sess",
                        message=dict(role="user", content="hello"),
                    ),
                    dict(
                        type="assistant",
                        timestamp=STAMP,
                        cwd="/code/proj",
                        sessionId="claude-sess",
                        requestId="req-1",
                        message=dict(
                            id="msg-1",
                            role="assistant",
                            model="claude-test-model",
                            usage=dict(
                                input_tokens=11,
                                output_tokens=22,
                                cache_read_input_tokens=33,
                                cache_creation_input_tokens=44,
                            ),
                        ),
                    ),
                ],
            )
            write_lines(
                home / ".codex" / "sessions" / "codex-sess.jsonl",
                [
                    dict(
                        type="session_meta",
                        timestamp=STAMP,
                        payload=dict(id="codex-sess", cwd="/code/proj", originator="codex_cli"),
                    ),
                    dict(
                        type="turn_context",
                        timestamp=STAMP,
                        payload=dict(turn_id="t1", model="codex-test-model", cwd="/code/proj"),
                    ),
                    dict(
                        type="token_usage_record",
                        timestamp=STAMP,
                        payload=dict(
                            response_id="resp-1",
                            turn_id="t1",
                            usage=dict(
                                input_tokens=100,
                                cached_input_tokens=60,
                                output_tokens=7,
                                reasoning_output_tokens=2,
                            ),
                        ),
                    ),
                ],
            )
            env = {k: v for k, v in os.environ.items() if k not in FOREIGN_ENV}
            env.update(HOME=str(home), ERG_STATE_DIR=str(root / "state"))
            proc = subprocess.run(
                [
                    sys.executable,
                    "-I",
                    "-B",
                    str(root / "bin" / "collect.py"),
                    "collect",
                    "--days",
                    "3650",
                    "--no-git",
                    "--no-metrics",
                    "--offline",
                ],
                cwd=root / "bin",
                env=env,
                capture_output=True,
                text=True,
                timeout=60,
            )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertNotIn("Traceback", proc.stderr)
        rows = [json.loads(line) for line in proc.stdout.splitlines() if line.strip()]
        self.assertEqual(rows[0]["t"], "hello")
        self.assertEqual(rows[-1]["t"], "done")
        sessions = {(r["tool"], r["session"]) for r in rows if r["t"] == "session"}
        self.assertIn(("claude", "claude-sess"), sessions)
        self.assertIn(("codex", "codex-sess"), sessions)
        llm = {r["tool"]: r for r in rows if r["t"] == "llm"}
        claude = llm["claude"]
        self.assertEqual(
            (claude["fresh_in"], claude["out"], claude["cache_read"], claude["cache_write"]),
            (11, 22, 33, 44),
        )
        self.assertEqual(claude["model"], "claude-test-model")
        codex = llm["codex"]
        self.assertEqual(
            (codex["fresh_in"], codex["cache_read"], codex["out"], codex["reasoning"]),
            (40, 60, 7, 2),
        )
        # Route enrichment needs the erg package; a lone copy skips it. A future
        # change to that behaviour should be deliberate.
        self.assertNotIn("route", {r["t"] for r in rows})


if __name__ == "__main__":
    unittest.main()
