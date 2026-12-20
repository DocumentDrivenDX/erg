"""Read local allowance and Dispatcher outcome evidence without running collection."""

import argparse
import json
import re
import sqlite3
import time
from collections import defaultdict
from contextlib import closing
from pathlib import Path
from typing import Any, Dict, List, Set, Tuple, cast

from . import accounting, fizeau_quota, hub_fields, orca_limits, rates, report_sqlite, store

AGENTS = frozenset(fizeau_quota.TOOLS) | frozenset(orca_limits.PROVIDERS)
WINDOWS = frozenset(
    (
        "primary",
        "secondary",
        "session",
        "five_hour",
        "weekly",
        "fable_weekly",
        "monthly",
        "daily",
        "5h",
        "7d",
        "spark",
        "pro",
    )
)
LIMITS = WINDOWS | AGENTS | {"codex_primary", "codex_secondary", "gemini_spark", "gemini_pro"}
USAGE_AGENTS = AGENTS | {"agy", "fizeau", "pi", "opencode", "omnigent", "local", "gateway"}
COUNTERS = ("fresh_in", "cache_read", "cache_write", "out")
PRICE_FIELDS = (
    "model",
    "channel",
    "as_of",
    "source",
    "price_kind",
    "input",
    "output",
    "cache_read",
    "cache_write_5m",
    "cache_write_1h",
    "tiers",
)
OUTCOMES = ("accepted", "failed")
MAX_INTEGER = 2**63 - 1
SCHEMA = """
CREATE TABLE IF NOT EXISTS placement_outcomes(
    job_id TEXT PRIMARY KEY NOT NULL,
    model TEXT NOT NULL,
    outcome TEXT NOT NULL CHECK(outcome IN ('accepted','failed')),
    finished_at INTEGER NOT NULL CHECK(finished_at > 0),
    duration_seconds INTEGER CHECK(duration_seconds >= 0)
);
CREATE INDEX IF NOT EXISTS placement_outcomes_finished ON placement_outcomes(finished_at);
"""


def _outcome(value):
    if value not in OUTCOMES:
        raise argparse.ArgumentTypeError("expected accepted or failed")
    return value


def add_arguments(parser):
    parser.add_argument("--database", default=store.DB_PATH)
    parser.add_argument("--days", type=int, default=30, help="usage and outcome lookback in days")
    parser.add_argument("--max-quota-age", type=int, default=1800, help="reading age in seconds")
    parser.add_argument("--pool-map", type=Path, help="JSON object from source IDs to pool labels")
    record = parser.add_subparsers(dest="placement_action").add_parser("record")
    record.add_argument("--database", default=argparse.SUPPRESS)
    record.add_argument("--job-id", required=True, help="stable Dispatcher job UUID")
    record.add_argument("--model", required=True)
    record.add_argument("--outcome", type=_outcome, metavar="{accepted,failed}", required=True)
    record.add_argument("--finished-at", type=int, required=True, help="Unix seconds")
    record.add_argument("--duration-seconds", type=int)


def _pool_map(path):
    if path is None:
        return {}
    pools = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(pools, dict) or any(
        not re.fullmatch(r"[0-9a-f]{64}", source)
        or not isinstance(label, str)
        or not re.fullmatch(r"[a-z][a-z0-9_-]{0,63}", label)
        or re.fullmatch(r"[0-9a-f]{64}", label)
        for source, label in pools.items()
    ):
        raise ValueError("invalid pool map")
    return pools


def _record(args, database):
    model = hub_fields.reduce_model(args.model)
    duration = args.duration_seconds
    if (
        not re.fullmatch(hub_fields.UUID, args.job_id)
        or model == "other"
        or not 0 < args.finished_at <= MAX_INTEGER
        or (duration is not None and not 0 <= duration <= args.finished_at)
    ):
        raise ValueError("record requires a job UUID, a known model and valid timestamps")
    row = (args.job_id, model, args.outcome, args.finished_at, duration)
    with closing(store.connect(database, initialize=False)) as db:
        db.executescript(SCHEMA)
        with db:
            inserted = db.execute(
                "INSERT INTO placement_outcomes VALUES(?,?,?,?,?) ON CONFLICT(job_id) DO NOTHING",
                row,
            ).rowcount
            saved = db.execute(
                "SELECT * FROM placement_outcomes WHERE job_id=?", (args.job_id,)
            ).fetchone()
            if saved != row:
                raise ValueError("conflicting outcome for this job")
    return {"stored": bool(inserted)}


def _label(value, allowed):
    if not value:
        return None
    return value if value in allowed else "other:" + accounting.digest(value)


def _allowance(now, age, ts, facts):
    agent, window, limit_id, raw_used, raw_minutes, raw_reset = facts
    used, minutes, reset = map(accounting.number, (raw_used, raw_minutes, raw_reset))
    reading = dict(
        agent=agent if agent in AGENTS else None,
        window=_label(window, WINDOWS),
        limit_id=_label(limit_id, LIMITS),
        observed_at=ts,
        used_percent=used if used is not None and used >= 0 else None,
        window_minutes=minutes if minutes is not None and minutes > 0 else None,
        resets_at=reset if reset is not None and reset > 0 else None,
        elapsed_percent=None,
        pace_percentage_points=None,
    )
    if now - ts > age:
        return dict(reading, status="stale", used_percent=None)
    if reset is not None and 0 < reset <= now:
        return dict(reading, status="expired")
    if used is None or used < 0 or minutes is None or minutes <= 0 or reset is None or reset <= 0:
        return dict(reading, status="incomplete")
    seconds = minutes * 60
    remaining = reset - ts
    if not 0 < remaining <= seconds:
        return dict(reading, status="invalid_window")
    elapsed = (1 - remaining / seconds) * 100
    return dict(
        reading,
        status="observed",
        elapsed_percent=round(elapsed, 4),
        pace_percentage_points=round(used - elapsed, 4),
    )


def _quota_rows(db, start, now):
    columns = {row[1] for row in db.execute("PRAGMA table_info(quota_events)")}
    # Older ledgers predate optional model/project context.
    context = ", ".join(field if field in columns else "NULL" for field in ("model", "project"))
    return db.execute(
        f"""SELECT ts, machine, tool, provider, provenance, account_key, subscription_key,
                   installation, session, limit_id, window, used_percent, window_minutes,
                   resets_at, {context}
            FROM quota_events
            WHERE ts BETWEEN ? AND ? AND COALESCE(window, '') NOT IN
                ('reset_history','reset_credits') AND event IN
                ('snapshot','reset_observed','window_exhausted','limit_reached')""",
        (start, now),
    )


def _pools(db, tables, now, age, mapping):
    sources: Dict[str, Set[str]] = defaultdict(set)
    latest: Dict[str, Tuple[int, set]] = {}
    for source, pool in mapping.items():
        sources[pool].add(source)
    if "quota_events" in tables:
        for row in _quota_rows(db, 1, now):
            ts, machine, tool, provider, provenance, account, subscription, install, session = row[
                :9
            ]
            limit_id, window, used, minutes, reset, model, project = row[9:]
            source = accounting.digest(
                machine,
                tool,
                provider,
                provenance,
                account,
                subscription,
                None if account or subscription else install or session,
                limit_id,
                window,
                model,
                project,
            )
            pool = mapping.get(source, source)
            sources[pool].add(source)
            if pool not in latest or ts > latest[pool][0]:
                latest[pool] = (ts, set())
            if ts == latest[pool][0]:
                latest[pool][1].add((tool, window, limit_id, used, minutes, reset))
    result = []
    for pool, ids in sorted(sources.items()):
        ts, facts = latest.get(pool, (None, ()))
        if not facts:
            reading = {"status": "no_recent_observation"}
        elif len(facts) > 1:
            reading = {
                "status": "stale" if now - ts > age else "conflicting_observations",
                "observed_at": ts,
                "used_percent": None,
                "pace_percentage_points": None,
            }
        else:
            reading = _allowance(now, age, ts, next(iter(facts)))
        result.append(dict(reading, pool=pool, source_ids=sorted(ids)))
    return result


def _models(db, tables, start, now):
    if "placement_outcomes" not in tables:
        return []
    return [
        dict(
            model=model,
            accepted=accepted,
            failed=total - accepted,
            success_rate=accepted / total,
            timed_jobs=timed,
            mean_duration_seconds=duration,
        )
        for model, total, accepted, timed, duration in db.execute(
            """SELECT model, COUNT(*), SUM(outcome='accepted'), COUNT(duration_seconds),
                      AVG(duration_seconds)
               FROM placement_outcomes WHERE finished_at BETWEEN ? AND ?
               GROUP BY model ORDER BY model""",
            (start, now),
        )
    ]


def _token_totals(db, tables, start, now):
    if "llm" not in tables:
        return []
    columns = ["tool", "model", "ts", *COUNTERS]
    calls = report_sqlite.calls_select(columns, db=db)
    evidence = f"SELECT {', '.join(columns)}, 0 AS summary FROM ({calls})"
    if "sessions" in tables:
        evidence += f""" UNION ALL
            SELECT tool, model, last_ts, summary_in, summary_cache_read, summary_cache_write,
                   summary_out, 1
            FROM (
                SELECT s.*, ROW_NUMBER() OVER (
                    PARTITION BY tool, session ORDER BY last_ts DESC, machine, uid
                ) AS rank
                FROM report_sessions s
                WHERE usage_status='summary_only' AND NOT EXISTS (
                    SELECT 1 FROM llm l WHERE l.tool=s.tool AND l.session=s.session
                    AND {report_sqlite.eligible("l")}
                )
            ) WHERE rank=1"""
    totals = ", ".join(
        f"CASE WHEN COUNT({name})=COUNT(*) THEN SUM({name}) END" for name in COUNTERS
    )
    return [
        dict(
            agent=_label(tool, USAGE_AGENTS),
            model=_label(model, hub_fields.public_models()),
            calls=calls_count,
            summary_sessions=summaries,
            **dict(zip(COUNTERS, counters)),
        )
        for tool, model, calls_count, summaries, *counters in db.execute(
            f"""WITH usage AS ({evidence})
                SELECT tool, model, COUNT(*)-SUM(summary), SUM(summary), {totals}
                FROM usage WHERE ts BETWEEN ? AND ?
                GROUP BY tool, model ORDER BY tool, model""",
            (start, now),
        )
    ]


def _published_prices():
    entries = cast(List[Dict[str, Any]], rates.load()["entries"])
    return [
        {field: entry[field] for field in PRICE_FIELDS if field in entry}
        for entry in entries
        if entry.get("price_kind") == "published"
    ]


def run(args):
    database = Path(args.database).expanduser().resolve()
    if args.placement_action == "record":
        return _record(args, database)
    if not 1 <= args.days <= 365 or not 1 <= args.max_quota_age <= 86400:
        raise ValueError("days must be 1..365 and max-quota-age 1..86400")
    try:
        mapping = _pool_map(args.pool_map)
    except (OSError, ValueError, RecursionError) as error:
        raise ValueError("invalid pool map") from error
    now = int(time.time())
    start = now - args.days * 86400
    if database.exists():
        with closing(store.open_readonly(str(database))) as db:
            db.execute("BEGIN")
            tables = {
                name for (name,) in db.execute("SELECT name FROM sqlite_master WHERE type='table'")
            }
            pools = _pools(db, tables, now, args.max_quota_age, mapping)
            models = _models(db, tables, start, now)
            tokens = _token_totals(db, tables, start, now)
    else:
        pools = _pools(None, set(), now, args.max_quota_age, mapping)
        models = []
        tokens = []
    return dict(
        as_of=now,
        quota_max_age_seconds=args.max_quota_age,
        quota_status=(
            "observed" if any(pool["status"] == "observed" for pool in pools) else "no_current_pace"
        ),
        pools=pools,
        outcomes_since=start,
        outcome_status="observed" if models else "no_recent_dispatcher_outcomes",
        models=models,
        usage_since=start,
        usage_status="observed" if tokens else "no_recent_token_usage",
        token_totals=tokens,
        published_prices=_published_prices(),
    )


def print_report(args, parser):
    try:
        result = run(args)
    except ValueError as error:
        parser.error(str(error))
    except (OSError, sqlite3.Error):
        parser.error("could not access the local placement database")
    print(json.dumps(result, indent=2))
