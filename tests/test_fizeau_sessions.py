"""Synthetic fizeau session logs projected into erg session rows.

Every fixture mirrors the exact event shape written by the fizeau session
logger (internal/core/agent.go Event envelope, internal/session/event.go
payloads, internal/core/stream.go StreamDelta). Invented data only; each
private-text sentinel must never appear in any stored field of a row.
"""

import json
import unittest
from unittest.mock import patch

from erg import collect, fizeau_sessions

SESSION_ID = "fixture-session-0001"
PARENT_ID = "fixture-parent-session-0002"
WORK_DIR = "/home/fixture/projects/erg-fizeau-demo"
# RFC3339 with nanoseconds, exactly as time.Time marshals over the wire.
START_TS = "2026-05-15T05:24:43.123456789Z"  # epoch seconds 1778822683
MID_TS = "2026-05-15T05:24:47.100000000Z"  # epoch seconds 1778822687
END_TS = "2026-05-15T05:24:51.987654321Z"  # epoch seconds 1778822691

PROMPT_SENTINEL = "SENTINEL-prompt-7d2f"
SYSTEM_SENTINEL = "SENTINEL-system-91ab"
MESSAGE_SENTINEL = "SENTINEL-message-3c8e"
TOOL_SENTINEL = "SENTINEL-tool-b441"
DELTA_SENTINEL = "SENTINEL-delta-58a2"
CONTENT_SENTINEL = "SENTINEL-content-c719"
OUTPUT_SENTINEL = "SENTINEL-output-e05d"
TOOL_IO_SENTINEL = "SENTINEL-tool-io-f3a6"
PRIVATE_SENTINELS = (
    PROMPT_SENTINEL,
    SYSTEM_SENTINEL,
    MESSAGE_SENTINEL,
    TOOL_SENTINEL,
    DELTA_SENTINEL,
    CONTENT_SENTINEL,
    OUTPUT_SENTINEL,
    TOOL_IO_SENTINEL,
)


def event(seq, kind, data, ts):
    return {"session_id": SESSION_ID, "seq": seq, "type": kind, "ts": ts, "data": data}


def start_event():
    """SessionStartData from fizeau internal/session/event.go."""
    return event(
        0,
        "session.start",
        {
            "parent_session_id": PARENT_ID,
            "provider": "fixture-provider",
            "model": "fixture-model",
            "selected_provider": "fixture-selected-provider",
            "work_dir": WORK_DIR,
            "max_iterations": 8,
            "prompt": PROMPT_SENTINEL,
            "system_prompt": SYSTEM_SENTINEL,
        },
        START_TS,
    )


def request_event():
    """LLMRequestData from fizeau internal/session/event.go."""
    return event(
        1,
        "llm.request",
        {
            "messages": [{"role": "user", "content": MESSAGE_SENTINEL}],
            "tools": [{"name": "bash", "description": TOOL_SENTINEL, "parameters": {}}],
            "model": "fixture-model",
            "max_tokens": 4096,
        },
        MID_TS,
    )


def delta_events():
    """StreamDelta events from fizeau internal/core/stream.go."""
    return [
        event(2, "llm.delta", {"content": DELTA_SENTINEL, "model": "fixture-model"}, MID_TS),
        event(3, "llm.delta", {"done": True}, MID_TS),
    ]


def response_event():
    """LLMResponseData from fizeau internal/session/event.go."""
    return event(
        4,
        "llm.response",
        {
            "content": CONTENT_SENTINEL,
            "usage": {
                "input": 100,
                "output": 40,
                "cache_read": 25,
                "cache_write": 10,
                "total": 140,
            },
            "cost_usd": 0.0123,
            "latency_ms": 812,
            "model": "fixture-model",
            "finish_reason": "stop",
        },
        MID_TS,
    )


def tool_call_event():
    """ToolCallData from fizeau internal/session/event.go; ignored by the reader."""
    return event(
        5,
        "tool.call",
        {
            "tool": "bash",
            "input": {"command": TOOL_IO_SENTINEL},
            "output": TOOL_IO_SENTINEL,
            "duration_ms": 12,
        },
        MID_TS,
    )


def end_event(tokens=None):
    """SessionEndData from fizeau internal/session/event.go."""
    data = {
        "status": "success",
        "outcome": "success",
        "cause": "completed",
        "stage": "harness",
        "output": OUTPUT_SENTINEL,
        "tokens": tokens
        if tokens is not None
        else {
            "input": 120,
            "output": 45,
            "cache_read": 30,
            "cache_write": 12,
            "total": 165,
        },
        "cost_usd": 0.0234,
        "cost_source": "reported",
        "duration_ms": 8321,
        "model": "fixture-model",
        "selected_provider": "fixture-selected-provider",
    }
    return event(6, "session.end", data, END_TS)


def fixture_events(**end_kwargs):
    return (
        [start_event(), request_event()]
        + delta_events()
        + [
            response_event(),
            tool_call_event(),
            end_event(**end_kwargs),
        ]
    )


class FizeauSessions(unittest.TestCase):
    def setUp(self):
        # Keep project_of() deterministic regardless of the host home directory.
        home = patch.object(collect, "HOME", "/nonexistent-home")
        home.start()
        self.addCleanup(home.stop)

    def row(self, events):
        return fizeau_sessions.session_row(events)

    def test_full_log_projects_one_session_row(self):
        row = self.row(fixture_events())
        self.assertEqual(row["t"], "session")
        self.assertEqual(row["uid"], "fizeau:" + SESSION_ID)
        self.assertEqual(row["tool"], "fizeau")
        self.assertEqual(row["session"], SESSION_ID)
        self.assertEqual(row["ts"], 1778822683)
        self.assertEqual(row["last_ts"], 1778822691)
        self.assertEqual(row["project"], "erg-fizeau-demo")
        self.assertEqual(row["surface"], "cli")
        self.assertEqual(row["usage_status"], "summary_only")
        self.assertEqual(row["provenance"], "reconstructed")
        self.assertEqual(row["parent_session"], PARENT_ID)
        self.assertEqual(row["provider"], "fixture-provider")
        self.assertEqual(row["summary_in"], 120)
        self.assertEqual(row["summary_out"], 45)
        self.assertEqual(row["summary_cache_read"], 30)
        self.assertEqual(row["summary_cache_write"], 12)

    def test_private_text_never_reaches_any_stored_field(self):
        row = self.row(fixture_events())
        serialized = json.dumps(row, sort_keys=True)
        for sentinel in PRIVATE_SENTINELS:
            self.assertNotIn(sentinel, serialized)
        leaked = {
            "prompt",
            "system_prompt",
            "messages",
            "tools",
            "output",
            "content",
            "usage",
            "tokens",
            "tool_calls",
        }
        self.assertFalse(leaked.intersection(row))
        # A second projection of the same log stays equally clean.
        again = json.dumps(self.row(fixture_events()), sort_keys=True)
        for sentinel in PRIVATE_SENTINELS:
            self.assertNotIn(sentinel, again)

    def test_missing_token_counts_stay_null_not_zero(self):
        row = self.row(fixture_events(tokens={"input": 7}))
        self.assertEqual(row["summary_in"], 7)
        self.assertIsNone(row["summary_out"])
        self.assertIsNone(row["summary_cache_read"])
        self.assertIsNone(row["summary_cache_write"])

    def test_absent_tokens_block_leaves_every_count_null(self):
        del_end = end_event()
        del del_end["data"]["tokens"]
        row = self.row(fixture_events()[:5] + [del_end])
        for field in ("summary_in", "summary_out", "summary_cache_read", "summary_cache_write"):
            self.assertIsNone(row[field])

    def test_reported_zero_count_is_preserved_as_zero(self):
        row = self.row(fixture_events(tokens={"input": 0, "output": 0, "total": 0}))
        self.assertEqual(row["summary_in"], 0)
        self.assertEqual(row["summary_out"], 0)
        self.assertIsNone(row["summary_cache_read"])

    def test_truncated_log_without_session_end_still_projects(self):
        row = self.row([start_event(), request_event(), response_event()])
        self.assertEqual(row["ts"], 1778822683)
        self.assertEqual(row["last_ts"], 1778822687)
        self.assertEqual(row["provider"], "fixture-provider")
        self.assertIsNone(row["summary_in"])
        self.assertIsNone(row["summary_out"])

    def test_unparseable_timestamps_are_skipped(self):
        bad = event(0, "session.start", {"provider": "fixture-provider"}, "not-a-time")
        row = self.row([bad, response_event()])
        self.assertEqual(row["ts"], 1778822687)
        self.assertEqual(row["last_ts"], 1778822687)

    def test_empty_log_raises(self):
        with self.assertRaises(ValueError):
            self.row([])

    def test_missing_identity_or_time_raises(self):
        anonymous = {"seq": 0, "type": "session.start", "ts": START_TS, "data": {}}
        with self.assertRaises(ValueError):
            self.row([anonymous])
        timeless = event(0, "session.start", {}, "not-a-time")
        with self.assertRaises(ValueError):
            self.row([timeless])

    def test_mixed_session_identities_raise(self):
        foreign = dict(start_event(), session_id="fixture-session-9999")
        with self.assertRaises(ValueError):
            self.row([start_event(), foreign])

    def test_non_event_records_raise(self):
        for bad in ("session.start", ["session", "start"], None, {"type": 7}):
            with self.assertRaises(ValueError):
                self.row([bad])

    def test_malformed_payloads_raise(self):
        with self.assertRaises(ValueError):
            self.row(fixture_events(tokens={"input": -1}))
        with self.assertRaises(ValueError):
            self.row(fixture_events(tokens={"input": 1.5}))
        with self.assertRaises(ValueError):
            self.row(fixture_events(tokens="nothemap"))
        broken = start_event()
        broken["data"]["provider"] = 5
        with self.assertRaises(ValueError):
            self.row([broken])


if __name__ == "__main__":
    unittest.main()
