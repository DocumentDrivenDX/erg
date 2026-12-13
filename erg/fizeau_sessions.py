"""Project one fizeau session log into a single erg session row.

A fizeau session log (``.fizeau/sessions/<id>.jsonl``) holds one JSON event
per line. The event shapes mirror the fizeau sources this reader was written
against (github.com/easel/fizeau @ d0203ff1, origin/master):

* ``internal/core/agent.go`` -- the ``Event`` envelope (``session_id``,
  ``seq``, ``type``, ``ts`` as RFC3339 UTC, ``data``) and the event type
  names ``session.start``, ``llm.request``, ``llm.delta``, ``llm.response``
  and ``session.end``; ``TokenUsage`` carries ``input``, ``output``,
  ``cache_read``, ``cache_write`` and ``total`` counters.
* ``internal/session/event.go`` -- ``SessionStartData`` (``provider``,
  ``model``, ``work_dir``, ``prompt``, ``system_prompt``,
  ``parent_session_id``), ``LLMRequestData`` (``messages``, ``tools``),
  ``LLMResponseData`` (``content``, ``usage``) and ``SessionEndData``
  (``status``, ``output``, ``tokens``, ``duration_ms``).
* ``internal/core/stream.go`` -- ``StreamDelta``, the ``llm.delta`` payload.
* ``internal/session/logger.go`` -- one marshalled event per JSONL line.

``session_row`` keeps routing metadata and the token counts reported by
``session.end``. Prompt text, system prompts, message history, tool
definitions and model output never reach any stored field, and a token count
that is absent stays ``None`` instead of becoming zero. The row uses the
field names and types of erg's other session readers (see
``erg.session_sources``): ``collect.session_record`` supplies ``uid``,
``ts``, ``tool``, ``project`` and ``provenance``, and the summary counters
land on the ``summary_*`` session columns. ``session.end``'s ``total`` is
not stored separately; it is the sum of the preserved counters.
"""

from typing import Any, Dict, Iterable, Optional, Tuple

from . import collect

TOOL = "fizeau"

# session.end data.tokens counters mapped onto erg's session summary fields.
TOKEN_FIELDS = (
    ("input", "summary_in"),
    ("output", "summary_out"),
    ("cache_read", "summary_cache_read"),
    ("cache_write", "summary_cache_write"),
)

# Portable ISO range and SQLite's integer domain, as in session_sources.
TS_MAX = 253402300799


def _payload(event: Any) -> str:
    """Validate one decoded log line and return its event type."""
    if not isinstance(event, dict):
        raise ValueError("invalid session event")
    kind = event.get("type")
    if not isinstance(kind, str):
        raise ValueError("invalid session event")
    return kind


def _identity(event: Any) -> str:
    sid = event.get("session_id")
    if not isinstance(sid, str) or not sid:
        raise ValueError("missing session identity")
    return sid


def _stamp(event: Any) -> Optional[int]:
    stamp = collect.parse_ts(event.get("ts"))
    return stamp if stamp is not None and 0 < stamp <= TS_MAX else None


def _scan(
    events: Iterable[Any],
) -> Tuple[
    Optional[str], Optional[int], Optional[int], Optional[Dict[str, Any]], Optional[Dict[str, Any]]
]:
    session: Optional[str] = None
    first_ts: Optional[int] = None
    last_ts: Optional[int] = None
    start: Optional[Dict[str, Any]] = None
    end: Optional[Dict[str, Any]] = None
    for event in events:
        kind = _payload(event)
        sid = _identity(event)
        if session is None:
            session = sid
        elif sid != session:
            raise ValueError("mixed session identities")
        stamp = _stamp(event)
        if stamp is not None:
            first_ts = stamp if first_ts is None else min(first_ts, stamp)
            last_ts = stamp if last_ts is None else max(last_ts, stamp)
        data = event.get("data")
        if kind == "session.start" and start is None and isinstance(data, dict):
            start = data
        elif kind == "session.end" and isinstance(data, dict):
            end = data
    return session, first_ts, last_ts, start, end


def _text(value: Any) -> Optional[str]:
    """Optional non-empty UTF-8 text; absent or empty values become None."""
    if value is None or value == "":
        return None
    if not isinstance(value, str):
        raise ValueError("invalid text field")
    value.encode("utf-8")
    return value


def _count(value: Any) -> Optional[int]:
    if value is None:
        return None
    if type(value) is not int or not 0 <= value < 2**63:
        raise ValueError("invalid token count")
    return value


def token_counts(end: Optional[Dict[str, Any]]) -> Dict[str, Optional[int]]:
    """session.end data.tokens as erg summary fields; absent counts stay None."""
    tokens: Any = (end or {}).get("tokens")
    if tokens is None:
        tokens = {}
    if not isinstance(tokens, dict):
        raise ValueError("invalid token usage")
    return {field: _count(tokens.get(key)) for key, field in TOKEN_FIELDS}


def session_row(events: Iterable[Any]) -> Dict[str, Any]:
    """Turn the events of one fizeau session log into one erg session row.

    Accepts already-decoded event dicts (one per ``.jsonl`` line). Only
    ``session.start`` and ``session.end`` payloads are read; every other
    event, including ``llm.request``, ``llm.delta``, ``llm.response`` and
    ``tool.call``, contributes timestamps only. Raises ``ValueError`` on an
    empty log, mixed session identities or malformed records.
    """
    session, ts, last_ts, start_data, end_data = _scan(events)
    if session is None:
        raise ValueError("missing session events")
    if ts is None:
        raise ValueError("missing session time")
    start = start_data or {}
    provider = _text(start.get("provider")) or _text(start.get("selected_provider"))
    parent = _text((end_data or {}).get("parent_session_id")) or _text(
        start.get("parent_session_id")
    )
    row: Dict[str, Any] = collect.session_record(
        TOOL,
        session,
        ts,
        _text(start.get("work_dir")) or "",
        last_ts=last_ts,
        surface="cli",
        parent_session=parent or "",
        provider=provider,
        usage_status="summary_only",
    )
    row.update(token_counts(end_data))
    return row
