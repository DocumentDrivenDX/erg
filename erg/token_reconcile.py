"""Token reconciliation: erg's per-session totals against native session counters.

For each session erg metered (canonical calls), erg's total is
fresh_in + cache_read + cache_write + out. The native total is the newest
cumulative ``total_tokens`` snapshot the agent reported for that session.
Sessions with no usable native total are counted as uncovered and never as
matching. Counters for sessions erg has no calls for are only counted.
"""

TOLERANCE = 0.02
BASIS = "native_session_counters"


def _erg_totals(db, relation):
    return {
        (r[0], r[1]): r[2]
        for r in db.execute(
            "SELECT tool,session,sum(coalesce(fresh_in,0)+coalesce(cache_read,0)"
            "+coalesce(cache_write,0)+coalesce(out,0)) FROM ("
            + relation
            + ") GROUP BY tool,session"
        )
    }


def _native_totals(db):
    if not db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='history_usage_snapshots'"
    ).fetchone():
        return {}
    return {
        (r[0], r[1]): r[2]
        for r in db.execute(
            "SELECT tool,session,total_tokens FROM (SELECT tool,session,total_tokens,"
            "ROW_NUMBER() OVER(PARTITION BY tool,session ORDER BY ts DESC,rowid DESC) AS n "
            "FROM history_usage_snapshots) WHERE n=1"
        )
    }


def _compare(erg, native, tolerance):
    diff = abs(erg - native)
    relative = diff / native if native else None
    return dict(
        erg_tokens=erg,
        native_tokens=native,
        abs_diff=diff,
        rel_diff=relative,
        within_tolerance=None if relative is None else relative <= tolerance,
    )


def token_reconciliation(db, relation, limit=200, tolerance=TOLERANCE):
    """Return per-session and aggregate reconciliation; ``relation`` is a canonical calls select."""
    erg = _erg_totals(db, relation)
    native = _native_totals(db)
    sessions = []
    uncovered = 0
    erg_sum = native_sum = 0
    for key in sorted(erg):
        if native.get(key) is None:
            uncovered += 1
            continue
        erg_sum += int(erg[key])
        native_sum += int(native[key])
        row = _compare(erg[key], native[key], tolerance)
        sessions.append(dict(tool=key[0], session=key[1], **row))
    total = _compare(erg_sum, native_sum, tolerance) if sessions else None
    sessions.sort(key=lambda r: r["abs_diff"], reverse=True)
    return dict(
        basis=BASIS,
        tolerance=tolerance,
        sessions_covered=len(sessions),
        sessions_uncovered=uncovered,
        counter_only_sessions=len(set(native) - set(erg)),
        aggregate=total,
        within_tolerance=None if total is None else total["within_tolerance"],
        sessions=sessions[:limit],
    )
