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
such as ``"in 3 hours"`` is never parsed. Emails, org names, account ids,
tokens, dollar amounts and pace are never copied into a row, and
``account_key``/``subscription_key`` stay empty strings. Timestamps follow
the erg contract (Unix seconds); fizeau's ``resets_at_unix`` is already a
Unix epoch.
"""

from typing import Any, Dict

from . import accounting

PROVENANCE = "fizeau_quota_cache"

# The four tools whose fizeau quota caches are projected. Other keys in the
# caches dict (or caches that are not snapshot dicts) are ignored.
TOOLS = ("claude", "codex", "gemini", "grok")


def _plan(cache):
    account = cache.get("account")
    plan = accounting.text(account.get("plan_type")) if isinstance(account, dict) else ""
    return plan or None


def _reset_unix(window):
    """The row reset clock is resets_at_unix only; phrases are never parsed."""
    value = accounting.number(window.get("resets_at_unix"))
    if value is None or value <= 0:
        return None
    return int(value)


def _row(tool, plan, limit_id, window, ts) -> Dict[str, Any]:
    return dict(
        t="quota",
        uid=accounting.digest(PROVENANCE, tool, limit_id, window, ts),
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


def events(caches, ts):
    """Quota event rows for parsed fizeau quota cache objects.

    ``caches`` is a dict keyed by tool ("claude", "codex", "gemini", "grok")
    whose values are the snapshot dicts fizeau wrote. Values that are not
    dicts, and keys outside :data:`TOOLS`, are skipped. Each snapshot yields
    one row per dict entry of its ``windows`` list; a snapshot without a
    windows list yields nothing, and the Claude headroom counts never become
    rows. A missing percentage stays null; a zero percentage stays zero.
    Raises ValueError when ``ts`` is not a positive number or ``caches`` is
    not a dict.
    """
    stamp = accounting.number(ts)
    if stamp is None or stamp <= 0:
        raise ValueError("observation timestamp must be positive")
    if not isinstance(caches, dict):
        raise ValueError("quota caches must be a tool-keyed dict")
    ts = int(stamp)
    rows = []
    for tool in TOOLS:
        cache = caches.get(tool)
        if not isinstance(cache, dict):
            continue
        plan = _plan(cache)
        windows = cache.get("windows")
        if not isinstance(windows, list):
            continue
        for window in windows:
            if not isinstance(window, dict):
                continue
            limit_id = accounting.text(window.get("limit_id")) or None
            name = accounting.text(window.get("name")) or None
            row = _row(tool, plan, limit_id, name, ts)
            row.update(
                used_percent=accounting.number(window.get("used_percent")),
                window_minutes=accounting.number(window.get("window_minutes")),
                resets_at=_reset_unix(window),
                event="snapshot",
            )
            rows.append(row)
    return rows
