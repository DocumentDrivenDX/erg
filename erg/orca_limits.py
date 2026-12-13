"""Cross-subscription quota rows from Orca managed-account readings.

Pure transformation of the ``rateLimits`` object emitted by
``orca account list --json`` into erg quota event rows: one row per window on
one clock. Nothing here runs the live command, reads session files or touches
a database; callers pass parsed reading(s) and an observation timestamp in Unix
seconds. Only window percentages, clock values and reset grants are retained.
Account ids, emails, tokens, extra-usage balances, dollar amounts and pace are
never copied into a row. Timestamps follow the erg contract (Unix seconds);
Orca readings carry millisecond epochs, which are converted here.
"""

from typing import Any, Dict

from . import accounting

PROVENANCE = "orca_account_list"

# Providers whose Orca reading describes subscription windows. Anything else
# (for example router totals) is ignored rather than guessed into quota rows.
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
    return int(number)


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
        used_percent=accounting.number(w.get("usedPercent")),
        window_minutes=accounting.number(w.get("windowMinutes")),
        resets_at=_epoch_seconds(w.get("resetsAt")),
        event="snapshot",
    )
    return row


def _grant_row(provider, plan, kind, resets_left, occurred_at, ts):
    row = _row(
        provider, plan, kind, "reset_history", ts, (provider, kind, occurred_at, resets_left)
    )
    row.update(
        reset_credits_available=resets_left,
        occurred_at=occurred_at,
        event="reset_credit_granted",
    )
    return row


def _readings(source):
    """Yield rate-limit readings from an account-list document, account list
    or bare reading. Account wrappers keep their identity fields out of the
    returned rows; only the nested reading is inspected."""
    if isinstance(source, dict):
        if isinstance(source.get("accounts"), list):
            source = source["accounts"]
        elif accounting.text(source.get("provider")):
            yield source
            return
        else:
            return
    if not isinstance(source, list):
        return
    for entry in source:
        if not isinstance(entry, dict):
            continue
        reading = entry.get("rateLimits")
        if isinstance(reading, dict):
            yield reading
        elif accounting.text(entry.get("provider")):
            yield entry


def events(source, ts):
    """Quota event rows for an ``orca account list --json`` document.

    ``source`` may be the whole document (an ``accounts`` list of account
    wrappers), a list of accounts, or bare rate-limit readings. Each supported
    provider yields one row per present named window (session, weekly, fable
    weekly, monthly) and per bucket window; a missing percentage stays null.
    A provider without any window yields one ``unread`` row instead of a zero.
    Every Claude reset grant becomes one ``reset_history`` row with the grant's
    kind as limit_id and its remaining resets; the grant id is not stored. A
    Codex reset-credit count that is not already one of those grants is written
    the same way. Raises ValueError when ``ts`` is not a positive number.
    """
    stamp = accounting.number(ts)
    if stamp is None or stamp <= 0:
        raise ValueError("observation timestamp must be positive")
    ts = int(stamp)
    rows = []
    granted = set()
    pending_credits = []
    for reading in _readings(source):
        provider = accounting.text(reading.get("provider"))
        if provider not in PROVIDERS:
            continue
        plan = _plan(reading)
        emitted = 0
        for key, window in WINDOWS:
            w = reading.get(key)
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
                for grant in items:
                    if not isinstance(grant, dict):
                        continue
                    left = accounting.number(grant.get("resetsLeft"))
                    if left is None or left != int(left) or left <= 0:
                        continue
                    kind = accounting.text(grant.get("kind")) or provider
                    occurred = _epoch_seconds(grant.get("endsAt"))
                    rows.append(_grant_row(provider, plan, kind, int(left), occurred, ts))
                    granted.add((occurred, int(left)))
        credits = reading.get("rateLimitResetCredits")
        if isinstance(credits, dict):
            count = accounting.number(credits.get("availableCount"))
            if count is not None and count > 0:
                # Deferred so the grant set is complete regardless of account order.
                pending_credits.append((provider, plan, int(count), credits.get("nextExpiresAt")))
    for provider, plan, count, next_expires in pending_credits:
        ended = _epoch_seconds(next_expires)
        # Skip when this credit count is already one of the grants.
        if (ended, count) not in granted:
            rows.append(_grant_row(provider, plan, provider, count, ended, ts))
    return rows
