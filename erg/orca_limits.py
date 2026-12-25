"""Cross-subscription quota rows from Orca managed-account readings.

Pure transformation of the ``rateLimits`` object — a dict keyed by provider —
found under ``result`` of ``orca account list --json`` into erg quota event
rows: one row per window on one clock. Nothing here runs the live command,
reads session files or touches a database; callers pass the parsed dict and an
observation timestamp in Unix seconds. Only window percentages, clock values
and reset grants are retained. Account ids, emails, tokens, usage metadata,
extra-usage balances and amounts, dollar figures and pace are never copied
into a row; grant ids only feed the uid digest and are never a stored field.
Timestamps follow the erg contract (Unix seconds); Orca readings carry
millisecond epochs, which are converted here.
"""

from typing import Any, Dict

from . import accounting, fizeau_quota

PROVENANCE = "orca_account_list"

# Providers whose Orca reading describes subscription windows. Other keys of
# the rateLimits dict (targets, configured flags, inactive accounts, or other
# tools such as router totals) are ignored rather than guessed into quota rows.
PROVIDERS = ("claude", "codex", "grok", "cursor", "copilot", "antigravity")

# Named windows in Orca readings, mapped onto erg window names.
WINDOWS = (
    ("session", "session"),
    ("weekly", "weekly"),
    ("fableWeekly", "fable_weekly"),
    ("monthly", "monthly"),
)


def _epoch_seconds(value):
    """Orca clocks are millisecond epochs; erg stores Unix seconds."""
    number = accounting.number(value)
    if number is None or number <= 0:
        return None
    if number >= 1e11:
        number /= 1000.0
    return int(number) if 1 <= number <= fizeau_quota.RESET_UNIX_MAX else None


def _reading(value, minimum):
    """A number below ``minimum`` is not a reading and stays unknown."""
    number = accounting.number(value)
    return None if number is None or number < minimum else number


def _plan(reading):
    plan = accounting.text(reading.get("planType"))
    return plan or None


def _bucket_name(bucket):
    for candidate in (bucket.get("name"), bucket.get("windowName"), bucket.get("id")):
        name = accounting.text(candidate)
        if name:
            return name
    return ""


def _row(provider, plan, limit_id, window, ts, uid_parts) -> Dict[str, Any]:
    return dict(
        t="quota",
        uid=accounting.digest(PROVENANCE, *uid_parts),
        ts=ts,
        tool=provider,
        session="",
        installation="",
        provider=provider,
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


def _window_row(provider, plan, window, w, ts):
    row = _row(provider, plan, provider, window, ts, (provider, provider, window, ts))
    row.update(
        used_percent=_reading(w.get("usedPercent"), 0),
        window_minutes=_reading(w.get("windowMinutes"), 1),
        resets_at=_epoch_seconds(w.get("resetsAt")),
        event="snapshot",
    )
    return row


def _grant_row(provider, plan, kind, resets_left, occurred_at, ts, seed):
    row = _row(
        provider,
        plan,
        kind,
        "reset_history",
        ts,
        (provider, kind, occurred_at, resets_left) + seed,
    )
    row.update(
        reset_credits_available=resets_left,
        occurred_at=occurred_at,
        event="reset_credit_granted",
    )
    return row


def events(rate_limits, ts):
    """Quota event rows for an Orca ``rateLimits`` object.

    ``rate_limits`` is the dict keyed by provider found under ``result`` of
    ``orca account list --json``. Values that are not reading dicts and keys
    outside :data:`PROVIDERS` are skipped. Each supported provider yields one
    row per present named window (session, weekly, fable weekly, monthly) and
    per bucket window; a missing percentage stays null. A provider without any
    window yields one ``unread`` row instead of a zero. Every Claude reset
    grant becomes one ``reset_history`` row with the grant's kind as limit_id
    and its remaining resets; the grant id only seeds the uid digest so two
    distinct grants never collide, and it is never stored. Codex
    ``rateLimitResetCredits`` is read for codex alone and yields one row the
    same way only when no grant already covers the same end time and count,
    comparing codex fields only. Raises ValueError when ``ts`` is not a
    positive number or ``rate_limits`` is not a dict.
    """
    stamp = accounting.number(ts)
    if stamp is None or stamp <= 0:
        raise ValueError("observation timestamp must be positive")
    if not isinstance(rate_limits, dict):
        raise ValueError("rate limits must be a provider-keyed dict")
    ts = int(stamp)
    rows = []
    granted = set()
    pending_credits = []
    for key, reading in rate_limits.items():
        provider = key if key in PROVIDERS else None
        if provider is None or not isinstance(reading, dict):
            continue
        plan = _plan(reading)
        emitted = 0
        for win_key, window in WINDOWS:
            w = reading.get(win_key)
            if isinstance(w, dict):
                rows.append(_window_row(provider, plan, window, w, ts))
                emitted += 1
        buckets = reading.get("buckets")
        if isinstance(buckets, list):
            for bucket in buckets:
                if not isinstance(bucket, dict):
                    continue
                name = _bucket_name(bucket)
                if name:
                    rows.append(_window_row(provider, plan, name, bucket, ts))
                    emitted += 1
        if not emitted:
            row = _row(provider, plan, provider, None, ts, (provider, provider, "unread", ts))
            row.update(event="unread")
            rows.append(row)
        if provider == "claude":
            doc = reading.get("claudeResetGrants")
            items = doc.get("grants") if isinstance(doc, dict) else None
            if isinstance(items, list):
                for position, grant in enumerate(items):
                    if not isinstance(grant, dict):
                        continue
                    left = accounting.number(grant.get("resetsLeft"))
                    if left is None or left != int(left) or left <= 0:
                        continue
                    kind = accounting.text(grant.get("kind")) or provider
                    occurred = _epoch_seconds(grant.get("endsAt"))
                    # The grant id separates identical grants inside the uid
                    # digest only; it is never stored as a field.
                    seed = (accounting.text(grant.get("id")) or "position:%d" % position,)
                    rows.append(_grant_row(provider, plan, kind, int(left), occurred, ts, seed))
                    granted.add((occurred, int(left)))
        if provider == "codex":
            credits = reading.get("rateLimitResetCredits")
            if isinstance(credits, dict):
                count = accounting.number(credits.get("availableCount"))
                if count is not None and count > 0:
                    # Deferred so the grant set is complete regardless of
                    # dict order; codex data is compared alone.
                    pending_credits.append((plan, int(count), credits.get("nextExpiresAt")))
    for plan, count, next_expires in pending_credits:
        ended = _epoch_seconds(next_expires)
        # Skip when a grant already covers this end time and count.
        if (ended, count) not in granted:
            rows.append(_grant_row("codex", plan, "codex", count, ended, ts, ()))
    return rows
