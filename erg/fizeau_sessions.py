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
* ``internal/sdk/openaicompat/client.go`` -- ``tokenUsage`` passes
  ``prompt_tokens`` through unchanged while reporting
  ``prompt_tokens_details.cached_tokens`` separately; OpenAI-style servers
  count cached tokens inside ``prompt_tokens``, so every provider built on
  this SDK reports cached-inclusive input.
* ``internal/harnesses/usage.go`` -- ``ParseUsageJSON`` normalizes the
  Claude/Codex/OpenAI-style usage objects the codex and grok harness streams
  carry; their input totals include cached reads.
* ``internal/provider/anthropic/anthropic.go`` -- the native Anthropic API
  reports uncached ``input_tokens`` beside ``CacheReadInputTokens``.
* ``internal/serviceimpl/session_log_runtime.go`` -- ``finalUsageToCoreTokens``
  copies harness usage counts into ``session.end`` ``tokens`` unchanged.

``session_row`` keeps routing metadata and the token counts reported by
``session.end``. Prompt text, system prompts, message history, tool
definitions and model output never reach any stored field, and a token count
that is absent stays ``None`` instead of becoming zero. The row uses the
field names and types of erg's other session readers (see
``erg.session_sources``): ``collect.session_record`` supplies ``uid``,
``ts``, ``tool``, ``project`` and ``provenance``, and the summary counters
land on the ``summary_*`` session columns.

erg's ``summary_in`` holds fresh (uncached) input only. Sources that report
cached-inclusive input (the openaicompat providers and the codex and grok
harnesses) get ``input - cache_read - cache_write``, as erg's grok and codex
readers do; an absent counter means zero because fizeau's ``TokenUsage``
omits zero counters when marshalling, so logs without cached tokens keep
their reported input. Sources that report uncached input only (anthropic,
the claude and claude-tui and opencode harnesses) keep ``input`` as
reported. A resolved harness name outranks provider names -- a harness owns
how its usage was parsed, so an uncached-only harness routed through a
cached-inclusive provider must not be subtracted twice -- with
``requested_harness`` kept as the last fallback. When nothing recorded
settles the question and any cached counter is above zero, ``summary_in``
stays ``None`` rather than guessing; no path may produce a negative count.
``usage_status`` follows ``collect``: ``summary_only`` once any counter was
stored, otherwise ``unknown`` (a missing ``session.end`` or tokens block).

``session.end``'s ``total`` is fizeau's own grand total under each source's
accounting -- for cached-inclusive providers the cached tokens sit inside
``input`` -- so it does not equal the sum of erg's separated ``summary_*``
counters and is deliberately not stored; erg derives totals downstream from
call and summary evidence.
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

# Providers whose reported input already includes cached tokens: each of
# these registers its ProviderName on fizeau's shared openaicompat base
# (internal/provider/<name>), which passes prompt_tokens through with the
# cached subset reported separately (internal/sdk/openaicompat/client.go).
CACHED_INPUT_PROVIDERS = frozenset(
    {
        "ds4",
        "llama-server",
        "lmstudio",
        "lucebox",
        "ollama",
        "omlx",
        "openai",
        "openrouter",
        "rapid-mlx",
        "vllm",
    }
)
# Harnesses whose parsed usage carries cached reads inside the input total
# (internal/harnesses/usage.go ParseUsageJSON over the codex and grok
# stream payloads).
CACHED_INPUT_HARNESSES = frozenset({"codex", "grok"})
# Providers reporting uncached input beside separate cache counters
# (internal/provider/anthropic/anthropic.go).
UNCACHED_INPUT_PROVIDERS = frozenset({"anthropic"})
# Harnesses emitting Anthropic-style usage (separate input_tokens and
# cache_read_input_tokens, internal/harnesses/claude-tui/stream.go) or
# opencode's separately counted input; their input needs no correction.
UNCACHED_INPUT_HARNESSES = frozenset({"claude", "claude-tui", "opencode"})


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
    try:
        sid.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError("invalid session identity encoding") from exc
    return sid


def _stamp(event: Any) -> Optional[int]:
    raw = event.get("ts")
    if isinstance(raw, bool):
        # bool is an int subclass; a true/false timestamp is corrupt, not epoch 0 or 1.
        return None
    stamp = collect.parse_ts(raw)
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


def _cached_in_input(start: Dict[str, Any], end: Dict[str, Any]) -> Optional[bool]:
    """Whether the recorded source counts cached tokens inside its input.

    True for a known cached-inclusive provider or harness, False for a known
    uncached-only one, None when nothing recorded settles it. Resolved
    harness names are consulted before provider names (a harness decides how
    its usage was parsed), then ``session.end``'s ``selected_provider`` and
    the start payload's provider fields, with ``requested_harness`` kept as
    the final fallback; within each group the first name appearing in either
    set decides.
    """
    groups = (
        (
            UNCACHED_INPUT_HARNESSES,
            CACHED_INPUT_HARNESSES,
            (end.get("resolved_harness"), start.get("resolved_harness")),
        ),
        (
            UNCACHED_INPUT_PROVIDERS,
            CACHED_INPUT_PROVIDERS,
            (end.get("selected_provider"), start.get("provider"), start.get("selected_provider")),
        ),
        (
            UNCACHED_INPUT_HARNESSES,
            CACHED_INPUT_HARNESSES,
            (end.get("requested_harness"), start.get("requested_harness")),
        ),
    )
    for uncached, cached_set, names in groups:
        for raw in names:
            name = _text(raw)
            if not name:
                continue
            lowered = name.lower()
            if lowered in uncached:
                return False
            if lowered in cached_set:
                return True
    return None


def _fresh_input(counts: Dict[str, Optional[int]], cached: Optional[bool]) -> Optional[int]:
    """Fresh (uncached) input tokens for erg's summary_in, never negative.

    Cached-inclusive sources fold cached tokens into input, so their fresh
    input is ``input - cache_read - cache_write`` (as erg/session_sources.py
    computes for grok and collect.py for codex); absent counters mean zero.
    Sources that report uncached input keep it as reported. An unknown source
    with any cached counter above zero cannot be resolved, so summary_in
    stays None instead of guessing.
    """
    reported = counts["summary_in"]
    cache_read = counts["summary_cache_read"] or 0
    cache_write = counts["summary_cache_write"] or 0
    if cached is True:
        if reported is None:
            return None
        fresh = reported - cache_read - cache_write
        return fresh if fresh >= 0 else None
    if cached is None and (cache_read > 0 or cache_write > 0):
        return None
    return reported


def session_row(events: Iterable[Any]) -> Dict[str, Any]:
    """Turn the events of one fizeau session log into one erg session row.

    Accepts already-decoded event dicts (one per ``.jsonl`` line). Only
    ``session.start`` and ``session.end`` payloads are read; every other
    event, including ``llm.request``, ``llm.delta``, ``llm.response`` and
    ``tool.call``, contributes timestamps only. Raises ``ValueError`` on an
    empty log, mixed session identities, non-UTF-8 session identities or
    malformed records.
    """
    session, ts, last_ts, start_data, end_data = _scan(events)
    if session is None:
        raise ValueError("missing session events")
    if ts is None:
        raise ValueError("missing session time")
    start = start_data or {}
    end = end_data or {}
    parent = _text(end.get("parent_session_id")) or _text(start.get("parent_session_id"))
    provider = (
        _text(end.get("selected_provider"))
        or _text(start.get("provider"))
        or _text(start.get("selected_provider"))
    )
    counts = token_counts(end_data)
    usage_status = (
        "summary_only" if any(value is not None for value in counts.values()) else "unknown"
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
        model=_text(end.get("model")),
        usage_status=usage_status,
    )
    row.update(counts)
    row["summary_in"] = _fresh_input(counts, _cached_in_input(start, end))
    return row
