"""Scorecard over a consistent snapshot of hub work and canonical calls."""

import json
from collections import defaultdict, deque

from . import hub_fields, rates, report_sqlite, session_usage
from .hub_fields import HubError

TOKENS = hub_fields.MAIN_TOKENS


def _linked_sessions(db, direct):
    """Walk down from listed sessions, stopping at conflicting parent evidence."""
    linked = dict(direct)
    pending = deque(linked)
    while pending:
        key = pending.popleft()
        tool, session = key
        for (child,) in db.execute(
            "SELECT DISTINCT session FROM sessions WHERE tool=? AND parent_session=?", key
        ):
            child_key = (tool, child)
            if child_key in direct or child_key in linked:
                continue
            parents = db.execute(
                "SELECT DISTINCT parent_session FROM sessions WHERE tool=? AND session=? "
                "AND parent_session<>'' LIMIT 2",
                child_key,
            ).fetchall()
            if parents == [(session,)]:
                linked[child_key] = linked[key]
                pending.append(child_key)
    return linked


def _owner(candidates, jobs, ts):
    if len(candidates) == 1:
        return candidates[0]
    matches = []
    for candidate in candidates:
        job = jobs[candidate]
        if job["started_at"] <= ts and (job["finished_at"] is None or ts < job["finished_at"]):
            matches.append(candidate)
    return matches[0] if len(matches) == 1 else None


def _row(agent, model):
    return dict(
        agent=agent,
        model=model,
        jobs=0,
        finished=0,
        first_reviewed=0,
        passed_first=0,
        rework_jobs=0,
        rework_rounds=0,
        seconds=0,
        jobs_without_usage=0,
        calls=0,
        unknown_token_calls=0,
        other_model_calls=0,
        other_model_jobs=0,
        **dict.fromkeys(TOKENS, 0),
    )


def _record_job(row, job, reviews):
    row["jobs"] += 1
    row["other_model_jobs"] += job["model"] == "other"
    if job["outcome"] == "finished":
        row["finished"] += 1
        row["seconds"] += job["finished_at"] - job["started_at"]
    first = reviews.get(1)
    row["first_reviewed"] += first is not None
    row["passed_first"] += first == "pass"
    rework = sum(verdict == "changes" for verdict in reviews.values())
    row["rework_rounds"] += rework
    row["rework_jobs"] += bool(rework)


def _finish_row(row, valuation):
    valuation = rates.finish(valuation)
    row["unpriced_calls"] = valuation["unpriced_calls"]
    if not row["calls"] or row["unknown_token_calls"]:
        row.update(dict.fromkeys(TOKENS))
    for side in ("low", "high"):
        known = (
            round(valuation[f"known_value_{side}_usd"], 6) if valuation["priced_calls"] else None
        )
        row[f"known_cost_{side}_usd"] = known
        row[f"cost_{side}_usd"] = (
            known if not row["jobs_without_usage"] and not row["unpriced_calls"] else None
        )


def _valuation(db, call, card):
    if call["model"] == "other":
        return None
    if call["model"] == "codex-auto-review":
        price = db.execute(
            "SELECT valuation FROM hub_review_prices WHERE machine=? AND uid=?",
            (call["machine"], call["uid"]),
        ).fetchone()
        if price is not None:
            return json.loads(price[0])
    return rates.value(call, card)


def _attributed_copies(db, direct, linked, selected):
    seen = set()
    fields = ",".join(session_usage.CALL_COLS)
    missing_tokens = " OR ".join(f"{field} IS NULL" for field in TOKENS)
    eligible = f"({report_sqlite.eligible()} OR {missing_tokens})"
    for key, jobs in sorted(linked.items()):
        if not any(job in selected for job in jobs):
            continue
        for (uid,) in db.execute(
            "SELECT DISTINCT uid FROM llm WHERE tool=? AND session=? AND " + eligible, key
        ):
            identity = (key[0], uid)
            if identity in seen:
                continue
            seen.add(identity)
            copies = (
                dict(zip(session_usage.CALL_COLS, values))
                for values in db.execute(
                    f"SELECT {fields} FROM llm WHERE tool=? AND uid=? AND {eligible} "
                    "ORDER BY out DESC,ts DESC,machine",
                    identity,
                )
            )
            by_session = {}
            for copy in copies:
                session = (copy["tool"], copy["session"])
                if session in linked:
                    by_session.setdefault(session, copy)
            preferred = {session: copy for session, copy in by_session.items() if session in direct}
            candidates = preferred or by_session
            job_ids = set().union(*(linked[session] for session in candidates))
            if len(candidates) > 1 and len(job_ids) > 1:
                if any(job in selected for job in job_ids):
                    yield None, ()
                continue
            session, copy = next(iter(candidates.items()))
            if any(job in selected for job in linked[session]):
                yield copy, linked[session]


def _attribute(db, direct, linked, jobs, selected, rows, valuations):
    card = rates.load(db)
    with_usage = set()
    ambiguous = 0
    for call, candidates in _attributed_copies(db, direct, linked, selected):
        winner = _owner(candidates, jobs, call["ts"]) if call else None
        if winner is None:
            ambiguous += 1
        elif winner in selected and call is not None:
            key = selected[winner]
            with_usage.add(winner)
            row = rows[key]
            row["calls"] += 1
            row["other_model_calls"] += call["model"] == "other"
            if any(call[field] is None for field in TOKENS):
                row["unknown_token_calls"] += 1
                rates.add(valuations[key], None)
            else:
                for field in TOKENS:
                    row[field] += call[field]
                rates.add(valuations[key], _valuation(db, call, card))
    for job_id in selected.keys() - with_usage:
        rows[selected[job_id]]["jobs_without_usage"] += 1
    return ambiguous


def _report(db, start, end):
    jobs = {key: json.loads(raw) for key, raw in db.execute("SELECT job_id,record FROM hub_jobs")}
    selected = {
        key: (job["agent"], job["model"])
        for key, job in jobs.items()
        if start <= job["started_at"] < end
    }
    rows = {key: _row(*key) for key in set(selected.values())}
    valuations = {key: rates.empty() for key in rows}
    reviews = defaultdict(dict)
    for job_id, round_number, record in db.execute("SELECT job_id,round,record FROM hub_reviews"):
        if job_id in selected:
            reviews[job_id][round_number] = json.loads(record)["verdict"]
    direct = defaultdict(list)
    for job_id, job in jobs.items():
        if job_id in selected:
            _record_job(rows[selected[job_id]], job, reviews[job_id])
        for link in job["sessions"]:
            direct[link["tool"], link["session"]].append(job_id)
    linked = _linked_sessions(db, direct)
    ambiguous = _attribute(db, direct, linked, jobs, selected, rows, valuations)
    for key, row in rows.items():
        _finish_row(row, valuations[key])
    return {
        "from": start,
        "to": end,
        "ambiguous_calls": ambiguous,
        "rows": [rows[key] for key in sorted(rows)],
    }


def scorecard(db, start, end):
    """Read all four inputs under one SQLite snapshot."""
    if not hub_fields.whole(start, -(2**63)) or not hub_fields.whole(end, -(2**63)) or start >= end:
        raise HubError(400, "bad_request")
    if db.in_transaction:
        return _report(db, start, end)
    db.execute("BEGIN")
    try:
        return _report(db, start, end)
    finally:
        db.rollback()
