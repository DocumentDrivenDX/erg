import contextlib
import io
import json
import os
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from erg import cli, collect, history, history_projection, session_sources, store, work_projection


class LocalSessions(unittest.TestCase):
    def setUp(self):
        with contextlib.ExitStack() as stack:
            self.root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
            self.state = self.root / "state"
            self.ledger = self.root / "ledger.db"
            stack.enter_context(
                patch.dict(os.environ, {"ERG_STATE_DIR": str(self.state)}, clear=True)
            )
            stack.enter_context(patch.object(collect, "HOME", str(self.root)))
            stack.enter_context(patch.object(collect, "STATE_DIR", str(self.state)))
            stack.enter_context(patch.object(collect, "PERF_STATE", str(self.state / "perf.state")))
            stack.enter_context(patch.object(collect, "PERF_FILE", str(self.state / "perf.jsonl")))
            stack.enter_context(patch.object(store, "connect", side_effect=self.open_ledger))
            self.addCleanup(stack.pop_all().close)
        self.now = int(time.time())

    def open_ledger(self):
        return self.connect(self.ledger)

    connect = staticmethod(store.connect)

    def write(self, relative, value):
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value) + "\n", encoding="utf-8")
        return path

    def collect_offline(self):
        # Count even intercepted calls that the caller catches and treats as unavailable.
        with contextlib.ExitStack() as stack:
            watched = [
                stack.enter_context(patch.object(obj, name, side_effect=AssertionError(name)))
                for obj, name in [
                    (subprocess, "Popen"),
                    (os, "system"),
                    (os, "posix_spawn"),
                    (os, "fork"),
                    (socket.socket, "connect"),
                    (socket.socket, "connect_ex"),
                    (socket, "getaddrinfo"),
                    (socket, "gethostbyname"),
                ]
                if hasattr(obj, name)
            ]
            stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
            cli.main(["collect", "--offline"])
            for mock in watched:
                mock.assert_not_called()

    def agy_index(self, root):
        root.mkdir(parents=True)
        start, end = (
            datetime.fromtimestamp(stamp, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
            + ".123456789+00:00"
            for stamp in (self.now - 900, self.now)
        )
        with contextlib.closing(sqlite3.connect(root / "conversation_summaries.db")) as db, db:
            db.execute(
                """CREATE TABLE conversation_summaries(
                conversation_id,last_user_input_time TEXT,last_modified_time TEXT,
                parent_conversation_id TEXT,preview TEXT)"""
            )
            db.execute(
                "INSERT INTO conversation_summaries VALUES(?,?,?,?,?)",
                (
                    "fixture-agy",
                    start,
                    end,
                    "fixture-parent",
                    "Invented private content",
                ),
            )

    def test_offline_collection_reads_all_three_formats_with_no_process_or_network(self):
        pi = self.write(
            ".pi/agent/sessions/sample/session.jsonl",
            dict(
                type="session", id="fixture-pi", version=3, timestamp=self.now, cwd="/code/fixture"
            ),
        )
        model = dict(provider="fixture-router", model="fixture-qwen")
        with pi.open("a", encoding="utf-8") as stream:
            for entry in [
                dict(type="model_change", provider=model["provider"], modelId=model["model"]),
                dict(
                    type="message",
                    id="answer",
                    message=dict(
                        role="assistant",
                        **model,
                        usage=dict(input=7, output=3, cacheRead=9, reasoning=2),
                    ),
                ),
                dict(
                    type="message",
                    id="unknown",
                    message=dict(role="assistant", **model, usage=dict(input=0, output=0)),
                ),
                dict(type="compaction", id="compact", usage=dict(input=21, output=4)),
                dict(type="compaction", id="partial", usage=dict(input=15)),
            ]:
                stream.write(json.dumps(dict(entry, timestamp=self.now + 1)) + "\n")
        for relative in (
            ".pi/agent/sessions/sample/archive.jsonl.zst",
            ".codex/sessions/archive.jsonl.zst",
            ".claude/projects/sample/archive.jsonl.zst",
        ):
            self.write(relative, {})
        self.write(
            ".grok/sessions/project/native/summary.json",
            dict(
                info=dict(id="fixture-grok", cwd="/code/example"),
                created_at=self.now - 100,
                updated_at=self.now - 5,
                session_summary="Invented private content",
            ),
        )
        self.write(
            ".grok/sessions/project/native/usage.json",
            dict(
                sessionId="fixture-grok",
                session=dict(
                    inputTokens=30, outputTokens=12, cachedReadTokens=4, cacheCreationTokens=0
                ),
                turns=[
                    dict(inputTokens=30, outputTokens=12, cachedReadTokens=4, cacheCreationTokens=0)
                ],
            ),
        )
        self.write(
            ".grok/sessions/project/prompt_history.jsonl",
            dict(
                session_id="fixture-legacy",
                timestamp=self.now - 10,
                prompt="Invented private content",
            ),
        )
        self.agy_index(self.root / "alternate")
        with patch.dict(os.environ, {"ANTIGRAVITY_APP_DATA_DIR": str(self.root / "alternate")}):
            self.collect_offline()
        with contextlib.closing(self.open_ledger()) as db:
            self.assertEqual(
                db.execute(
                    """SELECT session,usage_status,summary_in,summary_out FROM sessions
                   ORDER BY session"""
                ).fetchall(),
                [
                    ("fixture-agy", "unknown", None, None),
                    ("fixture-grok", "summary_only", 26, 12),
                    ("fixture-legacy", "unknown", None, None),
                    ("fixture-pi", "observed", None, None),
                ],
            )
            self.assertEqual(
                db.execute(
                    "SELECT kind,model,fresh_in,out,usage_kind FROM llm ORDER BY uid"
                ).fetchall(),
                [
                    ("main", "fixture-qwen", 7, 3, "observed"),
                    ("compaction", "unknown", 21, 4, "observed"),
                    ("compaction", "unknown", 15, None, "unknown"),
                    ("main", "fixture-qwen", 0, 0, "unknown"),
                ],
            )
            self.assertEqual(
                db.execute(
                    "SELECT last_ts-ts,parent_session FROM sessions WHERE tool='agy'"
                ).fetchone(),
                (900, "fixture-parent"),
            )

    def test_retained_pi_compaction_keeps_model_and_request_identity(self):
        with contextlib.closing(self.open_ledger()) as db:
            timestamp = history.enroll(db)["enrolled_at"] + 1
        path = self.write(
            ".pi/agent/sessions/fixture/fixture.jsonl",
            dict(type="session", id="enrolled", timestamp=timestamp),
        )
        with path.open("a", encoding="utf-8") as stream:
            stream.write(
                json.dumps(
                    dict(
                        type="compaction",
                        id="compact",
                        model="fixture-compact-model",
                        responseId="fixture-response",
                        requestId="fixture-request",
                        timestamp=timestamp,
                        usage=dict(input=5, output=2),
                    )
                )
                + "\n"
            )
        self.write(".codex/sessions/archive.jsonl.zst", {})
        self.collect_offline()
        with contextlib.closing(self.open_ledger()) as db:
            history_projection.run(db, budget=10, cpu_budget=True)
            self.assertEqual(
                db.execute(
                    "SELECT kind,model,request_id,response_id,fresh_in,out FROM llm"
                ).fetchall(),
                [
                    (
                        "compaction",
                        "fixture-compact-model",
                        "fixture-request",
                        "fixture-response",
                        5,
                        2,
                    )
                ],
            )

    def test_wrong_grok_usage_identity_leaves_usage_unknown(self):
        with self.assertRaisesRegex(ValueError, "does not match"):
            session_sources.grok_usage(
                dict(sessionId="different", session=dict(inputTokens=99)), "expected"
            )
        self.assertEqual(
            session_sources.grok_usage(
                dict(
                    sessionId="same",
                    session=dict(inputTokens=0, outputTokens=False),
                    turns=[dict(inputTokens=0, outputTokens=False)],
                ),
                "same",
            ),
            None,
        )

    def grok_header(self, sid="native", **fields):
        return self.write(
            ".grok/sessions/project/" + sid + "/summary.json",
            dict(info=dict(id=sid, cwd="/code/fixture"), created_at=self.now, **fields),
        )

    def sources(self, db):
        return {
            row["tool"]: row
            for (value,) in db.execute("SELECT payload FROM observations WHERE kind='source'")
            for row in (json.loads(value),)
        }

    def test_damaged_records_leave_other_sessions_importable(self):
        self.grok_header()
        self.grok_header("parent-object", parent_session_id={})
        for folder, sid, date in (("surrogate", "\ud800", self.now), ("huge-time", "huge", 1e30)):
            self.write(
                ".grok/sessions/project/" + folder + "/summary.json",
                dict(info=dict(id=sid), created_at=date),
            )
        deep = self.grok_header("deep")
        deep.write_text("[" * 5000 + "]" * 5000, encoding="utf-8")
        root = self.root / ".gemini/antigravity-cli"
        self.agy_index(root)
        with contextlib.closing(sqlite3.connect(root / "conversation_summaries.db")) as db, db:
            db.executemany(
                "INSERT INTO conversation_summaries VALUES(?,?,?,?,NULL)",
                [
                    ("zero", None, "0001-01-01 00:00:00+00:00", None),
                    (123, None, self.now, None),
                    ("bad-parent", None, self.now, sqlite3.Binary(b"bad-parent")),
                ],
            )
        self.collect_offline()
        with contextlib.closing(self.open_ledger()) as db:
            self.assertEqual(
                db.execute("SELECT session FROM sessions ORDER BY session").fetchall(),
                [("fixture-agy",), ("native",)],
            )
            sources = self.sources(db)
            self.assertEqual((sources["grok"]["errors"], sources["agy"]["errors"]), (4, 3))

    def test_offline_leaves_retained_codex_commit_work_queued(self):
        repo = self.root / "invented-repo"
        repo.mkdir()
        with contextlib.closing(self.open_ledger()) as db:
            timestamp = history.enroll(db)["enrolled_at"] + 1
        path = self.write(
            ".codex/sessions/fixture.jsonl",
            dict(
                type="session_meta",
                timestamp=timestamp,
                payload=dict(
                    id="offline-codex",
                    cwd=str(repo),
                    git=dict(repository_url="https://github.com/example/fixture"),
                ),
            ),
        )
        with path.open("a", encoding="utf-8") as stream:
            stream.write(
                json.dumps(
                    dict(
                        type="response_item",
                        timestamp=timestamp,
                        payload=dict(
                            type="function_call",
                            name="exec_command",
                            call_id="fixture-call",
                            arguments=json.dumps(dict(cmd="git commit -am fixture")),
                        ),
                    )
                )
                + "\n"
            )
        with patch.object(work_projection, "run", wraps=work_projection.run) as projection:
            self.collect_offline()
        projection.assert_not_called()
        with contextlib.closing(self.open_ledger()) as db:
            self.assertTrue(
                db.execute(
                    """SELECT 1 FROM history_work_pending q JOIN history_events e USING(event_id)
                   WHERE e.session='offline-codex' AND e.kind='response_item'"""
                ).fetchone()
            )

    def test_grok_breakdown_subtracts_cache_and_rejects_inconsistent_totals(self):
        def parse(**values):
            return session_sources.grok_usage(
                dict(sessionId="fixture", session=values, turns=[values]), "fixture"
            )

        totals = parse(
            inputTokens=100,
            outputTokens=10,
            cachedReadTokens=20,
            cacheCreationTokens=5,
            totalTokens=110,
        )
        self.assertEqual(
            session_sources.grok_session_usage(totals),
            dict(
                summary_in=75,
                summary_out=10,
                summary_cache_read=20,
                summary_cache_write=5,
                usage_status="summary_only",
            ),
        )
        for values in (
            dict(inputTokens=2, outputTokens=1, cachedReadTokens=3),
            dict(inputTokens=2, outputTokens=1, cacheCreationTokens=1),
            dict(inputTokens=2, outputTokens=1, totalTokens=4),
        ):
            self.assertIsNone(parse(**values))

    def test_existing_ledger_imports_old_sessions_and_late_usage(self):
        self.write(
            ".grok/sessions/project/old/summary.json",
            dict(info=dict(id="old"), created_at=self.now - 20 * 86400),
        )
        agy = self.root / ".gemini/antigravity-cli"
        self.agy_index(agy)
        with contextlib.closing(sqlite3.connect(agy / "conversation_summaries.db")) as db, db:
            db.execute(
                "UPDATE conversation_summaries SET last_modified_time=?,last_user_input_time=NULL",
                (datetime.fromtimestamp(self.now - 20 * 86400, timezone.utc).isoformat(),),
            )
        with patch.object(store, "last_sync", return_value=self.now):
            self.collect_offline()
            self.write(
                ".grok/sessions/project/old/usage.json",
                dict(
                    sessionId="old",
                    session=dict(
                        inputTokens=12, outputTokens=7, cachedReadTokens=2, cacheCreationTokens=0
                    ),
                    turns=[
                        dict(
                            inputTokens=12,
                            outputTokens=7,
                            cachedReadTokens=2,
                            cacheCreationTokens=0,
                        )
                    ],
                ),
            )
            self.collect_offline()
        with contextlib.closing(self.open_ledger()) as db:
            self.assertEqual(
                db.execute(
                    "SELECT session,summary_in,summary_out FROM sessions ORDER BY session"
                ).fetchall(),
                [("fixture-agy", None, None), ("old", 10, 7)],
            )

    def test_skips_external_links_fifo_and_oversize_with_visible_count(self):
        self.grok_header()
        outside = self.write(
            "outside/summary.json", dict(info=dict(id="outside"), created_at=self.now)
        )
        grok = self.root / ".grok/sessions"
        project = grok / "project"
        (project / "external-folder").symlink_to(outside.parent, target_is_directory=True)
        (grok / "external-project").symlink_to(outside.parent, target_is_directory=True)
        linked = self.grok_header("linked")
        linked.unlink()
        linked.symlink_to(outside)
        fifo = self.grok_header("fifo")
        fifo.unlink()
        os.mkfifo(fifo)
        self.grok_header("large").write_bytes(b" " * 1000)
        prompt = self.write(
            ".grok/sessions/project/prompt_history.jsonl",
            dict(session_id="legacy", timestamp=self.now),
        )
        prompt.write_bytes(b" " * 256 + b"\n" + prompt.read_bytes())
        agy = self.root / ".gemini/antigravity-cli"
        agy.mkdir(parents=True)
        (agy / "conversation_summaries.db").symlink_to(outside)
        with patch.object(session_sources, "SUMMARY_LIMIT", 512), patch.object(
            session_sources, "LINE_LIMIT", 128
        ):
            self.collect_offline()
        with contextlib.closing(self.open_ledger()) as db:
            self.assertEqual(
                db.execute("SELECT session FROM sessions ORDER BY session").fetchall(),
                [("legacy",), ("native",)],
            )
            sources = self.sources(db)
            self.assertEqual((sources["grok"]["skipped"], sources["agy"]["skipped"]), (6, 1))
            self.assertEqual(sources["grok"]["status"], "partial")

    def test_damaged_summary_does_not_retract_known_project_and_parent(self):
        path = self.grok_header(parent_session_id="fixture-parent")
        self.collect_offline()
        path.write_text("{", encoding="utf-8")
        self.write(
            ".grok/sessions/project/prompt_history.jsonl",
            dict(session_id="native", timestamp=self.now + 10),
        )
        self.collect_offline()
        with contextlib.closing(self.open_ledger()) as db:
            self.assertEqual(
                db.execute("SELECT project,parent_session,last_ts FROM sessions").fetchone(),
                ("fixture", "fixture-parent", self.now + 10),
            )
            payload = json.loads(
                db.execute("SELECT payload FROM observations WHERE kind='session'").fetchone()[0]
            )
            self.assertEqual(
                (payload["project"], payload["parent_session"]), ("fixture", "fixture-parent")
            )

    def test_offline_fresh_process_avoids_python38_platform_probe(self):
        script = """
import platform
import sys

def forbid(*args):
    raise AssertionError("platform probe")

platform.system = forbid

def audit(event, args):
    if event in ("subprocess.Popen", "socket.connect"):
        forbid()

sys.addaudithook(audit)
from erg import cli

cli.main(["collect", "--offline"])
"""
        result = subprocess.run(
            [sys.executable, "-c", script],
            env=dict(os.environ, HOME=str(self.root), ERG_DATABASE=str(self.ledger)),
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(result.returncode, 0, result.stderr)

    def grok_fixture_usage(self, sid, turns, parent=None, **overrides):
        created = overrides.pop("created_at", self.now)
        self.write(
            ".grok/sessions/project/" + sid + "/summary.json",
            dict(
                info=dict(id=sid, cwd="/code/fixture"), created_at=created, parent_session_id=parent
            ),
        )
        totals = {
            key: sum(turn[key] for turn in turns)
            for key in ("inputTokens", "outputTokens", "cachedReadTokens", "cacheCreationTokens")
            if turns and all(key in turn for turn in turns)
        }
        totals.update(overrides)
        return self.write(
            ".grok/sessions/project/" + sid + "/usage.json",
            dict(sessionId=sid, session=totals, turns=turns),
        )

    def test_grok_forks_subtract_only_an_exact_leading_prefix(self):
        parent = dict(
            turnNumber=1, inputTokens=20, outputTokens=4, cachedReadTokens=9, cacheCreationTokens=0
        )
        child = dict(
            turnNumber=2, inputTokens=16, outputTokens=6, cachedReadTokens=4, cacheCreationTokens=0
        )
        grandchild = dict(
            turnNumber=3, inputTokens=8, outputTokens=3, cachedReadTokens=2, cacheCreationTokens=0
        )
        self.grok_fixture_usage("a-grandchild", [parent, child, grandchild], "b-child")
        self.grok_fixture_usage("b-child", [parent, child], "z-parent")
        self.grok_fixture_usage("z-parent", [parent])
        self.grok_fixture_usage("missing-parent", [parent, child], "missing")
        # Same counters with different turn identity are not an exact match.
        self.grok_fixture_usage("changed-turn", [dict(parent, turnNumber=9), child], "z-parent")
        self.grok_fixture_usage("nonleading", [child, parent], "z-parent")
        self.grok_fixture_usage("all-inherited", [parent], "z-parent")
        self.grok_fixture_usage("mismatch", [parent, child], "z-parent", outputTokens=99)
        self.grok_fixture_usage("absent-turns", [], "z-parent", inputTokens=20, outputTokens=4)
        self.collect_offline()
        with contextlib.closing(self.open_ledger()) as db:
            self.assertEqual(
                db.execute(
                    """SELECT session,usage_status,summary_in,summary_out,summary_cache_read,
                          summary_cache_write FROM sessions ORDER BY session"""
                ).fetchall(),
                [
                    ("a-grandchild", "summary_only", 6, 3, 2, 0),
                    ("absent-turns", "unknown", None, None, None, None),
                    ("all-inherited", "summary_only", 0, 0, 0, 0),
                    ("b-child", "summary_only", 12, 6, 4, 0),
                    ("changed-turn", "unknown", None, None, None, None),
                    ("mismatch", "unknown", None, None, None, None),
                    ("missing-parent", "unknown", None, None, None, None),
                    ("nonleading", "unknown", None, None, None, None),
                    ("z-parent", "summary_only", 11, 4, 9, 0),
                ],
            )

    def test_grok_rerun_retracts_old_totals_and_preserves_missing_cache(self):
        original = dict(
            turnNumber=1, inputTokens=20, outputTokens=4, cachedReadTokens=9, cacheCreationTokens=0
        )
        extra = dict(
            turnNumber=2, inputTokens=16, outputTokens=6, cachedReadTokens=4, cacheCreationTokens=0
        )
        self.grok_fixture_usage("parent", [original])
        self.grok_fixture_usage("fork", [original, extra], "parent")
        self.grok_fixture_usage(
            "unknown-cache",
            [dict(turnNumber=1, inputTokens=20, outputTokens=4, cachedReadTokens=9)],
        )
        with contextlib.closing(self.open_ledger()) as db:
            seed = collect.session_record(
                "grok",
                "fork",
                self.now,
                parent_session="parent",
                summary_in=23,
                summary_out=10,
                summary_cache_read=13,
                summary_cache_write=0,
                usage_status="summary_only",
            )
            store.ingest(db, [json.dumps(seed)], machine=collect.machine_name())
        self.collect_offline()
        with contextlib.closing(self.open_ledger()) as db:
            self.assertEqual(
                db.execute(
                    "SELECT summary_in,summary_out FROM sessions WHERE session='fork'"
                ).fetchone(),
                (12, 6),
            )
        self.grok_fixture_usage("fork", [original, extra], "parent", outputTokens=99)
        self.collect_offline()
        with contextlib.closing(self.open_ledger()) as db:
            self.assertEqual(
                db.execute(
                    """SELECT session,usage_status,summary_in,summary_out,summary_cache_read,
                          summary_cache_write FROM sessions WHERE session<>'parent' ORDER BY session"""
                ).fetchall(),
                [
                    ("fork", "unknown", None, None, None, None),
                    ("unknown-cache", "summary_only", None, 4, 9, None),
                ],
            )
            journal = {
                row["session"]: row
                for (payload,) in db.execute(
                    "SELECT payload FROM observations WHERE kind='session'"
                )
                for row in (json.loads(payload),)
            }
            self.assertEqual(journal["fork"]["usage_status"], "unknown")
            self.assertTrue(
                all(
                    journal["fork"].get(field) is None
                    for field in (
                        "summary_in",
                        "summary_out",
                        "summary_cache_read",
                        "summary_cache_write",
                    )
                )
            )
            self.assertIsNone(journal["unknown-cache"]["summary_cache_write"])

    def test_grok_rerun_preserves_usage_when_evidence_is_unavailable(self):
        original = dict(
            turnNumber=1, inputTokens=20, outputTokens=4, cachedReadTokens=9, cacheCreationTokens=0
        )
        extra = dict(
            turnNumber=2, inputTokens=16, outputTokens=6, cachedReadTokens=4, cacheCreationTokens=0
        )
        self.grok_fixture_usage("parent", [original])
        for sid in ("folder-gone", "parent-gone", "summary-busy", "usage-busy"):
            self.grok_fixture_usage(sid, [original, extra], "parent")
            prompt = self.root / ".grok/sessions/project/prompt_history.jsonl"
            with prompt.open("a", encoding="utf-8") as stream:
                stream.write(json.dumps(dict(session_id=sid, timestamp=self.now)) + "\n")
        self.collect_offline()
        project = self.root / ".grok/sessions/project"
        for sid, filename in (
            ("folder-gone", None),
            ("parent-gone", None),
            ("summary-busy", "summary.json"),
            ("usage-busy", "usage.json"),
        ):
            with self.subTest(sid=sid):
                folder = project / ("parent" if sid == "parent-gone" else sid)
                if filename is None:
                    backup = self.root / "saved-fixture"
                    folder.rename(backup)
                    try:
                        self.collect_offline()
                    finally:
                        backup.rename(folder)
                else:
                    path = folder / filename
                    original_bytes = path.read_bytes()
                    path.write_bytes(b'{"unfinished":')
                    try:
                        self.collect_offline()
                    finally:
                        path.write_bytes(original_bytes)
                with contextlib.closing(self.open_ledger()) as db:
                    expected = ("summary_only", 12, 6, 4, 0)
                    fields = (
                        "usage_status",
                        "summary_in",
                        "summary_out",
                        "summary_cache_read",
                        "summary_cache_write",
                    )
                    self.assertEqual(
                        db.execute(
                            "SELECT " + ",".join(fields) + " FROM sessions WHERE session=?", (sid,)
                        ).fetchone(),
                        expected,
                    )
                    payload = json.loads(
                        db.execute(
                            "SELECT payload FROM observations WHERE kind='session' "
                            "AND json_extract(payload,'$.session')=?",
                            (sid,),
                        ).fetchone()[0]
                    )
                    self.assertEqual(tuple(payload.get(field) for field in fields), expected)

    def test_grok_rejects_own_turn_that_ended_before_fork(self):
        stamp = datetime.fromtimestamp(self.now, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        original = dict(
            turnNumber=1,
            inputTokens=20,
            outputTokens=4,
            cachedReadTokens=9,
            cacheCreationTokens=0,
            endedAt=stamp + ".100000000Z",
        )
        own = dict(
            turnNumber=2,
            inputTokens=16,
            outputTokens=6,
            cachedReadTokens=4,
            cacheCreationTokens=0,
            endedAt=stamp + ".800000000Z",
        )
        self.grok_fixture_usage("parent", [original])
        self.grok_fixture_usage("fork", [original, own], "parent", created_at=stamp + ".500000000Z")
        self.collect_offline()
        with contextlib.closing(self.open_ledger()) as db:
            self.assertEqual(
                db.execute(
                    "SELECT usage_status,summary_out FROM sessions WHERE session='fork'"
                ).fetchone(),
                ("summary_only", 6),
            )
        self.grok_fixture_usage(
            "fork",
            [original, dict(own, endedAt=stamp + ".499999999Z")],
            "parent",
            created_at=stamp + ".500000000Z",
        )
        self.collect_offline()
        with contextlib.closing(self.open_ledger()) as db:
            self.assertEqual(
                db.execute(
                    "SELECT usage_status,summary_out FROM sessions WHERE session='fork'"
                ).fetchone(),
                ("unknown", None),
            )
