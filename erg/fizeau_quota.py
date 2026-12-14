"""Quota rows from the fizeau subscription quota caches.

Pure transformation of the four quota cache objects fizeau persists under
``~/.local/state/fizeau`` (``claude-quota.json``, ``codex-quota.json``,
``gemini-quota.json``, ``grok-quota.json``) into erg quota event rows: one
row per quota window, never a session token row. Nothing here reads a cache
file, runs a fizeau probe or touches a database; callers pass the parsed
snapshot dicts and an observation timestamp in Unix seconds.

Cache shapes (fizeau v0.17.5, read-only source review): every snapshot has
``windows`` (a list of ``harnesses.QuotaWindow``), ``captured_at``,
``source`` and an optional ``account`` (``harnesses.AccountInfo`` with
``email``, ``plan_type``, ``org_name``). Claude adds absolute headroom
counts (``five_hour_remaining``/``_limit``, ``weekly_remaining``/``_limit``)
which are not windows and yield no rows; Gemini adds a free-form ``detail``.
Each window carries ``name``, optional ``limit_id``, ``limit_name``,
``window_minutes``, ``used_percent``, a human-readable ``resets_at`` phrase,
an optional ``resets_at_unix`` epoch and ``state``.

Only window percentages, clock values and the plan label are retained. The
row's ``resets_at`` is ``resets_at_unix`` when present, else null; a phrase
such as ``"in 3 hours"`` is never parsed. A negative ``used_percent``, and a
``window_minutes`` that is missing or 0 or less (fizeau writes 0 for Gemini
tier windows and Claude extra-usage windows), are stored as null. Emails,
org names, account ids, tokens, dollar amounts and pace are never copied
into a row, ``account_key``/``subscription_key`` stay empty strings, and
each window's list position joins the uid digest so duplicate or unnamed
windows never collide. Timestamps follow the erg contract (Unix seconds);
fizeau's ``resets_at_unix`` is already a Unix epoch.

A cache file is attacker-influenceable local state, so a value SQLite cannot
bind intact never becomes a row: text carrying an unpaired UTF-16 surrogate
raises UnicodeEncodeError at bind time, and an integer outside the signed
64-bit domain raises OverflowError, both downstream in store.ingest instead
of here. Each such window is rejected before emission and reported through
the caller's ``rejects`` list so its source degrades while every other row
and source still collects.
"""

import math
from typing import Any, Dict

from . import accounting

PROVENANCE = "fizeau_quota_cache"

# SQLite binds integers inside a signed 64-bit domain; anything larger
# overflows the store rather than the reader.
INT64_MIN = -(2**63)
INT64_MAX = 2**63 - 1

# Portable ISO epoch bound (9999-12-31T23:59:59Z in Unix seconds); a reset
# clock past it is not a retained reading.
RESET_UNIX_MAX = 253402300799

# The four tools whose fizeau quota caches are projected. Other keys in the
# caches dict (or caches that are not snapshot dicts) are ignored.
TOOLS = ("claude", "codex", "gemini", "grok")


def _hostile(value):
    """True when a retained row value cannot reach the store intact."""
    if isinstance(value, str):
        try:
            value.encode("utf-8")
        except UnicodeEncodeError:
            return True
    elif isinstance(value, int) and not isinstance(value, bool):
        return not INT64_MIN <= value <= INT64_MAX
    elif isinstance(value, float):
        return not math.isfinite(value) or not INT64_MIN <= value <= INT64_MAX
    return False


def _plan(cache):
    account = cache.get("account")
    plan = accounting.text(account.get("plan_type")) if isinstance(account, dict) else ""
    return plan or None


def _reset_unix(window):
    """The row reset clock is resets_at_unix only; phrases are never parsed.

    A clock below 1 or beyond the portable ISO epoch bound is not a reset
    reading and stays null; a fractional value is never truncated to zero.
    """
    value = accounting.number(window.get("resets_at_unix"))
    if value is None or value < 1 or value > RESET_UNIX_MAX:
        return None
    return int(value)


def _used(window):
    value = accounting.number(window.get("used_percent"))
    return None if value is None or value < 0 else value


def _minutes(window):
    # A zero or negative window length is not a reading; fizeau's Gemini
    # parser leaves WindowMinutes unset and Claude extra usage writes 0.
    value = accounting.number(window.get("window_minutes"))
    if value is None or value <= 0:
        return None
    if isinstance(value, float) and value.is_integer() and INT64_MIN <= value <= INT64_MAX:
        return int(value)
    return value


def _row(tool, plan, limit_id, window, ts, position) -> Dict[str, Any]:
    return dict(
        t="quota",
        uid=accounting.digest(PROVENANCE, tool, limit_id, window, position, ts),
        ts=ts,
        tool=tool,
        session="",
        installation="",
        provider=tool,
        account_key="",
        subscription_key="",
        plan=plan,
        limit_id=limit_id,
        window=window,
        used_percent=None,
        window_minutes=None,
        resets_at=None,
        reset_credits_available=None,
        occurred_at=None,
        event=None,
        provenance=PROVENANCE,
    )


def events(caches, ts, rejects=None):
    """Quota event rows for parsed fizeau quota cache objects.

    ``caches`` is a dict keyed by tool ("claude", "codex", "gemini", "grok")
    whose values are the snapshot dicts fizeau wrote. Values that are not
    dicts, and keys outside :data:`TOOLS`, are skipped. Each snapshot yields
    one row per dict entry of its ``windows`` list; a snapshot without a
    windows list yields nothing, and the Claude headroom counts never become
    rows. A missing percentage stays null; a zero percentage stays zero. A
    negative percentage, and a window_minutes that is missing or 0 or less,
    stay null. The window's list position joins the uid digest so two
    windows with the same limit_id and name, or two unnamed windows, never
    collide. Raises ValueError when ``ts`` is not an int in ``[1, 2**63 - 1]``
    or ``caches`` is not a dict.

    A window whose retained values include text with an unpaired UTF-16
    surrogate or an integer outside SQLite's signed 64-bit domain is dropped
    instead of crashing collection; when ``rejects`` is a list, each dropped
    window appends its ``(tool, position)`` so the caller can count the
    source as degraded while other rows still emit.
    """
    if isinstance(ts, bool) or not isinstance(ts, int) or not 1 <= ts <= INT64_MAX:
        raise ValueError("observation timestamp must be an integer in [1, 2**63 - 1]")
    if not isinstance(caches, dict):
        raise ValueError("quota caches must be a tool-keyed dict")
    rows = []
    for tool in TOOLS:
        cache = caches.get(tool)
        if not isinstance(cache, dict):
            continue
        plan = _plan(cache)
        windows = cache.get("windows")
        if not isinstance(windows, list):
            continue
        for position, window in enumerate(windows):
            if not isinstance(window, dict):
                continue
            limit_id = accounting.text(window.get("limit_id")) or None
            name = accounting.text(window.get("name")) or None
            used = _used(window)
            minutes = _minutes(window)
            reset = _reset_unix(window)
            retained = (plan, limit_id, name, used, minutes, reset)
            if any(_hostile(value) for value in retained) or isinstance(minutes, float):
                # Reject before emitting a row; the caller degrades its source.
                if rejects is not None:
                    rejects.append((tool, position))
                continue
            row = _row(tool, plan, limit_id, name, ts, position)
            row.update(
                used_percent=used,
                window_minutes=minutes,
                resets_at=reset,
                event="snapshot",
            )
            rows.append(row)
    return rows
