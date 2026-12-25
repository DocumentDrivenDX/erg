"""Shared reduction and validation for the hub's usage-only profile."""

import hashlib
import json
import re
import uuid
from functools import lru_cache
from pathlib import Path

from . import unified

FIELDS = {
    "llm": frozenset(
        "uid ts tool session model kind fresh_in cache_read cache_write out reasoning "
        "cache_write_5m cache_write_1h usage_kind".split()
    ),
    "session": frozenset("uid ts last_ts tool session kind parent_session usage_status".split()),
}
UUID = r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}"
SESSION_SHAPES = {"claude": UUID + r"|[0-9a-f]{16,40}", "codex": UUID}
MODEL = r"[A-Za-z0-9][A-Za-z0-9.:-]{0,127}"
MODEL_PROVIDERS = {"anthropic", "openai", "google", "openrouter", "deepseek", "xai", "qwen"}


@lru_cache(maxsize=1)
def public_models():
    card = json.loads(Path(__file__).with_name("rate_card.json").read_text())
    return (
        frozenset(card["aliases"])
        | {entry["model"] for entry in card["entries"]}
        | {
            "codex-auto-review",
            "other",
        }
    )


def reduce_model(value):
    if not matches(MODEL, value):
        return "other"
    provider, sep, model = value.partition(":")
    if not sep:
        model = provider
    elif provider not in MODEL_PROVIDERS:
        return "other"
    return model if model in public_models() else "other"


CALL_PREFIX = {"claude": "c", "codex": "x"}
MAIN_TOKENS = ("fresh_in", "cache_read", "cache_write", "out")
TOKENS = frozenset(
    "fresh_in cache_read cache_write out reasoning cache_write_5m cache_write_1h".split()
)
KINDS = {"main", "subagent", "review", "compaction"}
USAGE_STATES = {"observed", "unknown", "summary_only"}
BODY_KEYS = {"schema_version", "machine", "kind", "ts", "payload", "content_hash"}
RECORD_KEYS = {"record_id", "record_revision", "record_kind", "body"}


class HubError(ValueError):
    """A safe error code for the eventual HTTP boundary."""

    def __init__(self, status, code, reason=None):
        super().__init__(code)
        self.status = status
        self.code = code
        self.reason = reason or code


def matches(pattern, value):
    return isinstance(value, str) and re.fullmatch(pattern, value) is not None


def whole(value, minimum=0):
    return type(value) is int and minimum <= value < 2**63


def session_id(tool, session):
    return (
        isinstance(tool, str) and tool in SESSION_SHAPES and matches(SESSION_SHAPES[tool], session)
    )


OPAQUE_ID = UUID + r"|sha256:[0-9a-f]{64}"
BEARER_TOKEN = r"[A-Za-z0-9._~+/\-]{1,512}=*"
MACHINE_ID = r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}"


def new_machine_id():
    """Allocate the identity to persist for a hub enrollment."""
    return str(uuid.uuid4())


def opaque_id(value):
    if matches(OPAQUE_ID, value):
        return value
    return "sha256:" + hashlib.sha256(value.encode("utf-8", "surrogatepass")).hexdigest()


def _valid_uid(kind, tool, session, uid):
    if kind == "session":
        return uid == f"{tool}:{session}"
    if not isinstance(uid, str):
        return False
    head, _, tail = uid.partition(":")
    return head == CALL_PREFIX[tool] and matches(OPAQUE_ID, tail)


def _valid_value(key, value):
    if key in TOKENS:
        return value is None or whole(value)
    if key == "last_ts":
        return whole(value, 1)
    if key == "model":
        return isinstance(value, str) and value == reduce_model(value)
    if key == "kind":
        return isinstance(value, str) and value in KINDS
    if key in ("usage_kind", "usage_status"):
        return isinstance(value, str) and value in USAGE_STATES
    return True


def _check_fields(kind, payload):
    if not isinstance(kind, str) or kind not in FIELDS:
        raise HubError(422, "unsupported_record", "record_kind")
    if not isinstance(payload, dict) or not payload.keys() <= FIELDS[kind]:
        raise HubError(422, "unsupported_record", "payload_fields")
    tool, session = payload.get("tool"), payload.get("session")
    if not isinstance(tool, str) or tool not in SESSION_SHAPES:
        raise HubError(422, "unsupported_record", "tool")
    if not session_id(tool, session):
        raise HubError(422, "unsupported_record", "session_id")
    if not _valid_uid(kind, tool, session, payload.get("uid")):
        raise HubError(422, "unsupported_record", "uid")
    parent = payload.get("parent_session", "")
    if parent != "" and not session_id(tool, parent):
        raise HubError(422, "unsupported_record", "parent_session")
    if not whole(payload.get("ts"), 1) or not all(
        _valid_value(key, value) for key, value in payload.items()
    ):
        raise HubError(422, "unsupported_record", "field_value")


def reduce_observation(row, machine):
    """Reduce a local observations row into a wire record, or raise a safe skip reason."""
    if not matches(MACHINE_ID, machine):
        raise HubError(400, "bad_request")
    kind = row["kind"]
    if kind not in FIELDS:
        raise HubError(422, "unsupported_record", "record_kind")
    payload = {
        key: value for key, value in json.loads(row["payload"]).items() if key in FIELDS[kind]
    }
    if "parent_session" in payload and not session_id(
        payload.get("tool"), payload["parent_session"]
    ):
        payload["parent_session"] = ""
    uid = payload.get("uid")
    if not isinstance(uid, str) or not uid:
        raise HubError(422, "unsupported_record", "uid")
    if unified.normalize(row["machine"], dict(payload, t=kind))[0] != row["event_id"]:
        raise HubError(400, "bad_request")
    if kind == "llm":
        tool = payload.get("tool")
        prefix = CALL_PREFIX.get(tool) if isinstance(tool, str) else None
        if prefix:
            head, _, tail = uid.partition(":")
            payload["uid"] = prefix + ":" + opaque_id(tail if head == prefix else uid)
        payload["model"] = reduce_model(payload.get("model"))
    _check_fields(kind, payload)
    record_id, _, _, ts, _, content_hash = unified.normalize(machine, dict(payload, t=kind))
    return dict(
        record_id=record_id,
        record_revision=row["seq"],
        record_kind="usage_evidence",
        body=dict(
            schema_version=1,
            machine=machine,
            kind=kind,
            ts=ts,
            payload=payload,
            content_hash=content_hash,
        ),
    )


def validate_record(record, machine):
    """Return an ingest event after checking the wire record and machine binding."""
    if (
        not isinstance(record, dict)
        or record.keys() != RECORD_KEYS
        or record["record_kind"] != "usage_evidence"
        or not whole(record["record_revision"], 1)
    ):
        raise HubError(422, "unsupported_record")
    body = record["body"]
    if (
        not isinstance(body, dict)
        or body.keys() != BODY_KEYS
        or not whole(body["schema_version"], 1)
        or body["schema_version"] != 1
    ):
        raise HubError(422, "unsupported_record")
    kind, payload = body["kind"], body["payload"]
    _check_fields(kind, payload)
    if not matches(MACHINE_ID, machine) or body["machine"] != machine:
        raise HubError(403, "forbidden")
    event = dict(payload, t=kind)
    identity, _, _, ts, _, content_hash = unified.normalize(machine, event)
    if not whole(body["ts"], 1) or (identity, ts, content_hash) != (
        record["record_id"],
        body["ts"],
        body["content_hash"],
    ):
        raise HubError(400, "bad_request")
    if kind == "llm":
        event.setdefault("model", "other")
    return event
