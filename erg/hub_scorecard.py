"""Scorecard over a consistent snapshot of hub work, session totals and calls."""

import json
from collections import defaultdict
from decimal import Decimal

from . import hub_calls, hub_fields, hub_prices
from .hub_fields import HubError

TOKENS = hub_fields.MAIN_TOKENS


def _linked_sessions(db, direct, selected):
    """Walk down from the sessions that selected jobs list, to the next listed session."""
    linked = {}
    for identity, jobs in direct.items():
        if not any(job in selected for job in jobs):
            continue
        row = db.execute("SELECT id FROM sessions WHERE tool=? AND session=?", identity).fetchone()
        pending = [row[0]] if row else []
        while pending:
            session = pending.pop()
            linked[session] = jobs
            pending.extend(
                child
                for child, *name in db.execute(
                    "SELECT id,tool,session FROM sessions WHERE parent=?", (session,)
                )
                if tuple(name) not in direct and child not in linked
            )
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


def _finish_row(row, cost):
    row["unpriced_calls"] = cost.unpriced
    if not row["calls"] or row["unknown_token_calls"]:
        row.update(dict.fromkeys(TOKENS))
    for side in ("low", "high"):
        known = cost.dollars(side)
        row[f"known_cost_{side}_usd"] = known
        row[f"cost_{side}_usd"] = (
            known if not row["jobs_without_usage"] and not row["unpriced_calls"] else None
        )


class _Usage:
    """Add up usage for the selected jobs."""

    def __init__(self, db, names, direct, jobs, selected, rows):
        self.db = db
        self.names = names
        self.direct = direct
        self.jobs = jobs
        self.selected = selected
        self.rows = rows
        self.costs = {key: hub_prices.Total() for key in rows}
        self.sums = defaultdict(lambda: [0] * (1 + len(hub_calls.SUMS)))
        self.with_usage = set()
        self.ambiguous = 0
        self.listed = {}

    def add(self, job, model, group, calls, sums):
        self.with_usage.add(job)
        totals = self.sums[self.selected[job], model, group]
        for index, amount in enumerate((calls, *sums)):
            totals[index] += amount

    def finish(self):
        for (key, model, group), (calls, *sums) in self.sums.items():
            row = self.rows[key]
            row["calls"] += calls
            row["other_model_calls"] += calls * (model == "other")
            row["unknown_token_calls"] += calls * (group == hub_calls.UNKNOWN)
            for field, amount in zip(TOKENS, sums):
                row[field] += amount
            if not hub_prices.compared_with_parents(model, self.names.card):
                price = hub_calls.group_price(model, group, sums, self.names.card)
                self.costs[key].add(price, calls)
        for job in self.selected.keys() - self.with_usage:
            self.rows[self.selected[job]]["jobs_without_usage"] += 1
        for key, row in self.rows.items():
            _finish_row(row, self.costs[key])

    def read(self, linked):
        seen = set()
        for session, jobs in linked.items():
            alone = len(jobs) == 1
            if alone:
                for model, group, calls, *sums in self.db.execute(
                    "SELECT model,price_group,calls,fresh_in,cache_read,cache_write,out,"
                    "cache_write_5m,cache_write_1h FROM session_totals WHERE session=?",
                    (session,),
                ):
                    self.add(jobs[0], self.names.models[model], group, calls, sums)
            keys = self.db.execute(
                "SELECT DISTINCT key FROM calls WHERE session=?" + " AND apart=1" * alone,
                (session,),
            ).fetchall()
            for (key,) in keys:
                if key in seen:
                    continue
                ranked = self.names.ranked(self.names.copies(key))
                # A copy that does not count leaves the call to the sessions where one does.
                if any(copy["session"] == session for copy in ranked):
                    seen.add(key)
                    self.read_call(ranked)

    def claim(self, session):
        """Return the nearest listed session's jobs, and whether this session is listed."""
        if session not in self.listed:
            jobs, seen, number = None, set(), session
            while jobs is None and number is not None and number not in seen:
                seen.add(number)
                *name, number = self.db.execute(
                    "SELECT tool,session,parent FROM sessions WHERE id=?", (number,)
                ).fetchone()
                jobs = self.direct.get(tuple(name))
            self.listed[session] = jobs, len(seen) == 1
        return self.listed[session]

    def read_call(self, ranked):
        """Choose the copy and the job of one call under work rule 6."""
        by_session = {}
        for copy in ranked:
            if self.claim(copy["session"])[0] is not None:
                by_session.setdefault(copy["session"], copy)
        listed = {session: copy for session, copy in by_session.items() if self.claim(session)[1]}
        candidates = listed or by_session
        jobs = set().union(*(self.claim(session)[0] or () for session in candidates))
        if not any(job in self.selected for job in jobs):
            return
        winner = None
        if len(candidates) == 1 or len(jobs) == 1:
            session, copy = next(iter(candidates.items()))
            winner = _owner(self.claim(session)[0], self.jobs, copy["ts"])
        if winner is None:
            self.ambiguous += 1
        elif winner in self.selected:
            self.add_call(winner, copy)

    def add_call(self, job, copy):
        group, sums = self.names.group(copy)
        self.add(job, copy["model"], group, 1, sums)
        if hub_prices.compared_with_parents(copy["model"], self.names.card):
            self.costs[self.selected[job]].add(self.review_price(copy))

    def review_price(self, copy):
        saved = self.db.execute(
            "SELECT low,high FROM review_prices WHERE call=?", (copy["id"],)
        ).fetchone()
        if saved is not None:
            return Decimal(saved[0]), Decimal(saved[1])
        seen = [
            self.names.models[model] for (model,) in self.db.execute("SELECT * FROM review_models")
        ]
        return hub_prices.review(copy, seen, self.names.card, complete=False)


def _decode(records):
    """Decode many small records in one call, which is faster than one by one."""
    return json.loads("[" + ",".join(records) + "]")


def _report(db, start, end, card):
    records = _decode(raw for (raw,) in db.execute("SELECT record FROM hub_jobs"))
    jobs = {job["job_id"]: job for job in records}
    selected = {
        key: (job["agent"], job["model"])
        for key, job in jobs.items()
        if start <= job["started_at"] < end
    }
    rows = {key: _row(*key) for key in set(selected.values())}
    reviews = defaultdict(dict)
    for review in _decode(
        raw for job, raw in db.execute("SELECT job_id,record FROM hub_reviews") if job in selected
    ):
        reviews[review["job_id"]][review["round"]] = review["verdict"]
    direct = defaultdict(list)
    for job_id, job in jobs.items():
        if job_id in selected:
            _record_job(rows[selected[job_id]], job, reviews[job_id])
        for link in job["sessions"]:
            direct[link["tool"], link["session"]].append(job_id)
    usage = _Usage(db, hub_calls.Names(db, card), direct, jobs, selected, rows)
    usage.read(_linked_sessions(db, direct, selected))
    usage.finish()
    return {
        "from": start,
        "to": end,
        "ambiguous_calls": usage.ambiguous,
        "rows": [rows[key] for key in sorted(rows)],
    }


def scorecard(db, start, end, card=None):
    """Read all four inputs under one SQLite snapshot."""
    if not hub_fields.whole(start, -(2**63)) or not hub_fields.whole(end, -(2**63)) or start >= end:
        raise HubError(400, "bad_request")
    card = card or hub_prices.load()
    if db.in_transaction:
        return _report(db, start, end, card)
    db.execute("BEGIN")
    try:
        return _report(db, start, end, card)
    finally:
        db.rollback()
