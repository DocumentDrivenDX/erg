"""Scorecard over a consistent snapshot of hub work, session totals and calls."""

import json
from collections import defaultdict
from decimal import Decimal

from . import hub_calls, hub_fields, hub_prices
from .hub_fields import HubError

TOKENS = hub_fields.MAIN_TOKENS


def _chunks(values, size=500):
    items = tuple(values)
    return (items[index : index + size] for index in range(0, len(items), size))


def _linked_sessions(db, direct, selected):
    """Walk down from the sessions that selected jobs list, to the next listed session."""
    roots = [
        (identity, jobs) for identity, jobs in direct.items() if any(j in selected for j in jobs)
    ]
    if not roots:
        return {}
    by_tool = defaultdict(list)
    for tool, name in (identity for identity, _jobs in roots):
        by_tool[tool].append(name)
    session_ids = {}
    for tool, names in by_tool.items():
        for chunk in _chunks(names):
            marks = ",".join("?" * len(chunk))
            for sid, name in db.execute(
                f"SELECT id,session FROM sessions WHERE tool=? AND session IN ({marks})",
                (tool, *chunk),
            ):
                session_ids[tool, name] = sid
    linked = {}
    frontier = []
    for identity, jobs in roots:
        sid = session_ids.get(identity)
        if sid is not None:
            linked[sid] = jobs
            frontier.append((sid, jobs))
    while frontier:
        parents = {sid: jobs for sid, jobs in frontier}
        next_frontier = []
        for chunk in _chunks(list(parents)):
            marks = ",".join("?" * len(chunk))
            for child, tool, name, parent in db.execute(
                f"SELECT id,tool,session,parent FROM sessions WHERE parent IN ({marks})", chunk
            ):
                if (tool, name) not in direct and child not in linked:
                    jobs = parents[parent]
                    linked[child] = jobs
                    next_frontier.append((child, jobs))
        frontier = next_frontier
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

    def __init__(
        self, db, names, direct, jobs, selected, rows, settled=(), per_job=False, source=None
    ):
        self.db = db
        self.names = names
        self.direct = direct
        self.jobs = jobs
        self.selected = selected
        self.rows = rows
        self.settled = set(settled)
        self.per_job = per_job
        self.source = source
        self.costs = (
            defaultdict(hub_prices.Total) if per_job else {key: hub_prices.Total() for key in rows}
        )
        self.sums = defaultdict(lambda: [0] * (1 + len(hub_calls.SUMS)))
        self.with_usage = set()
        self.ambiguous = 0
        self.ambiguous_sets = defaultdict(int)
        self.listed = {}
        self.late = [0, 0, 0, 0, 0]

    def add(self, job, model, group, calls, sums):
        self.with_usage.add(job)
        key = (job, model, group) if self.per_job else (self.selected[job], model, group)
        totals = self.sums[key]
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
        if not linked:
            return
        unsettled_alone = []
        settled_alone = []
        alone_sessions = []
        shared_sessions = []
        for session, jobs in linked.items():
            if len(jobs) == 1:
                alone_sessions.append(session)
                if jobs[0] not in self.settled:
                    unsettled_alone.append(session)
                elif self.per_job:
                    settled_alone.append(session)
            else:
                shared_sessions.append(session)
        # A settled job keeps the figures saved when it closed.
        for chunk in _chunks(unsettled_alone):
            if self.source is None:
                marks = ",".join("?" * len(chunk))
                totals = self.db.execute(
                    "SELECT session,model,price_group,calls,fresh_in,cache_read,cache_write,out,"
                    f"cache_write_5m,cache_write_1h FROM session_totals WHERE session IN ({marks})",
                    chunk,
                )
            else:
                totals = self.source.alone_totals(chunk)
            for session, model, group, calls, *sums in totals:
                self.add(linked[session][0], self.names.models[model], group, calls, sums)
        for chunk in _chunks(settled_alone):
            # Already saved. A later call in this session is dropped, so count it now.
            if self.source is None:
                marks = ",".join("?" * len(chunk))
                late_rows = self.db.execute(
                    "SELECT calls,fresh_in,cache_read,cache_write,out FROM session_totals "
                    f"WHERE session IN ({marks})",
                    chunk,
                )
            else:
                late_rows = self.source.late_totals(chunk)
            for calls, fresh_in, cache_read, cache_write, out in late_rows:
                self.add_late(calls, fresh_in, cache_read, cache_write, out)
        seen = set()

        def take(session, key, copies):
            if key in seen:
                return
            ranked = self.names.ranked(copies)
            # A copy that does not count leaves the call to the sessions where one does.
            if any(copy["session"] == session for copy in ranked):
                seen.add(key)
                self.read_call(ranked)

        for sessions, apart_only in ((alone_sessions, True), (shared_sessions, False)):
            for chunk in _chunks(sessions):
                if self.source is None:
                    clause = " AND apart=1" if apart_only else ""
                    marks = ",".join("?" * len(chunk))
                    cursor = self.db.execute(
                        f"SELECT DISTINCT session,key FROM calls WHERE session IN ({marks}){clause}",
                        chunk,
                    )
                    while True:
                        rows = cursor.fetchmany(500)
                        if not rows:
                            break
                        for session, key in rows:
                            take(session, key, self.names.copies(key))
                else:
                    for session, key in self.source.call_keys(chunk, apart_only=apart_only):
                        take(session, key, self.source.copies(key))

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
        if not jobs:
            if self.per_job and ranked:
                self.add_late_call(ranked[0])
            return
        if not any(job in self.selected for job in jobs):
            return
        winner = None
        if len(candidates) == 1 or len(jobs) == 1:
            session, copy = next(iter(candidates.items()))
            winner = _owner(self.claim(session)[0], self.jobs, copy["ts"])
        if winner is None:
            if self.per_job:
                self.ambiguous_sets[frozenset(jobs)] += 1
            else:
                self.ambiguous += 1
        elif winner not in self.settled and winner in self.selected:
            self.add_call(winner, copy)
        elif self.per_job and winner in self.settled:
            self.add_late_call(copy)

    def add_late(self, calls, fresh_in, cache_read, cache_write, out):
        self.late[0] += calls
        self.late[1] += fresh_in
        self.late[2] += cache_read
        self.late[3] += cache_write
        self.late[4] += out

    def add_late_call(self, copy):
        amounts = [copy[field] if type(copy[field]) is int else 0 for field in TOKENS]
        self.add_late(1, *amounts)

    def add_call(self, job, copy):
        group, sums = self.names.group(copy)
        self.add(job, copy["model"], group, 1, sums)
        if hub_prices.compared_with_parents(copy["model"], self.names.card):
            bucket = job if self.per_job else self.selected[job]
            self.costs[bucket].add(self.review_price(copy))

    def _figures(self, saving):
        """Exact unrounded figures for the jobs closing is allowed to save."""
        costs = {job: hub_prices.Total() for job in saving}
        blank = dict(
            calls=0, unknown_token_calls=0, other_model_calls=0, **dict.fromkeys(TOKENS, 0)
        )
        usage = {job: dict(blank) for job in saving}
        for (job, model, group), (calls, *sums) in self.sums.items():
            if job not in usage:
                continue
            slot = usage[job]
            slot["calls"] += calls
            slot["other_model_calls"] += calls * (model == "other")
            slot["unknown_token_calls"] += calls * (group == hub_calls.UNKNOWN)
            for field, amount in zip(TOKENS, sums):
                slot[field] += amount
            if not hub_prices.compared_with_parents(model, self.names.card):
                price = hub_calls.group_price(model, group, sums, self.names.card)
                costs[job].add(price, calls)
        rows = []
        for job in saving:
            extra = self.costs.get(job)
            if extra is not None and extra.priced:
                costs[job].add((extra.low, extra.high), extra.priced)
            if extra is not None and extra.unpriced:
                costs[job].add(None, extra.unpriced)
            cost, slot = costs[job], usage[job]
            low = high = None
            if cost.priced:
                low, high = format(cost.low, "f"), format(cost.high, "f")
            rows.append(
                (
                    job,
                    slot["calls"],
                    str(slot["fresh_in"]),
                    str(slot["cache_read"]),
                    str(slot["cache_write"]),
                    str(slot["out"]),
                    slot["unknown_token_calls"],
                    slot["other_model_calls"],
                    cost.priced,
                    cost.unpriced,
                    low,
                    high,
                )
            )
        ambiguous = [
            (json.dumps(sorted(names), separators=(",", ":")), count)
            for names, count in sorted(
                self.ambiguous_sets.items(), key=lambda item: sorted(item[0])
            )
        ]
        return rows, ambiguous

    def review_price(self, copy):
        if "call_key" in copy:
            saved = self.db.execute(
                "SELECT low,high FROM review_prices WHERE call_key=? AND computer=?",
                (copy["call_key"], copy["computer"]),
            ).fetchone()
        else:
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


def _apply_saved(usage, row):
    job_id, calls, fresh_in, cache_read, cache_write, out = row[:6]
    unknown, other, priced, unpriced, low, high = row[6:]
    if calls:
        usage.with_usage.add(job_id)
    record = usage.rows[usage.selected[job_id]]
    record["calls"] += calls
    record["unknown_token_calls"] += unknown
    record["other_model_calls"] += other
    for field, amount in zip(TOKENS, (fresh_in, cache_read, cache_write, out)):
        # Sums are text: two legal call counts already pass a signed 64-bit integer.
        record[field] += int(amount)
    cost = usage.costs[usage.selected[job_id]]
    if low is not None:
        cost.add((Decimal(low), Decimal(high)), priced)
    if unpriced:
        cost.add(None, unpriced)


def _add_saved(db, usage):
    chosen = tuple(usage.selected)
    for start in range(0, len(chosen), 500):
        chunk = chosen[start : start + 500]
        marks = ",".join("?" * len(chunk))
        rows = db.execute(
            "SELECT job_id,calls,fresh_in,cache_read,cache_write,out,unknown_token_calls,"
            "other_model_calls,priced,unpriced,low,high FROM closed_jobs "
            f"WHERE job_id IN ({marks})",
            chunk,
        )
        for row in rows:
            _apply_saved(usage, row)


def _add_ambiguous(db, usage):
    if not usage.selected:
        return
    for jobs, calls in db.execute("SELECT jobs,calls FROM closed_ambiguous"):
        if any(job in usage.selected for job in json.loads(jobs)):
            usage.ambiguous += calls


def _records_for(db, job_ids):
    """Job records for this group only. An empty group reads no job table."""
    raw = []
    chosen = tuple(job_ids)
    for start in range(0, len(chosen), 500):
        chunk = chosen[start : start + 500]
        marks = ",".join("?" * len(chunk))
        raw.extend(
            row[0]
            for row in db.execute(f"SELECT record FROM hub_jobs WHERE job_id IN ({marks})", chunk)
        )
    return _decode(raw)


def _settled_in(db, job_ids):
    found = set()
    chosen = tuple(job_ids)
    for start in range(0, len(chosen), 500):
        chunk = chosen[start : start + 500]
        marks = ",".join("?" * len(chunk))
        found.update(
            row[0]
            for row in db.execute(
                f"SELECT job_id FROM closed_jobs WHERE job_id IN ({marks})", chunk
            )
        )
    return found


def job_usage(db, saving, sessions, card, group):
    """Figures for unsettled jobs from the calls still stored.

    Settled jobs stay competitors. A session claimed by several jobs is read from
    its calls: the session totals mix those jobs, so they cannot be split.
    Only the jobs in this group are loaded. Sessions with none are still read,
    so a call that nobody claims is counted as late.
    """
    chosen = set(sessions)
    jobs = {job["job_id"]: job for job in _records_for(db, group)}
    selected = {job_id: (job["agent"], job["model"]) for job_id, job in jobs.items()}
    direct = defaultdict(list)
    for job_id, job in jobs.items():
        for link in job["sessions"]:
            direct[link["tool"], link["session"]].append(job_id)
    settled = _settled_in(db, group)
    usage = _Usage(
        db,
        hub_calls.Names(db, card),
        direct,
        jobs,
        selected,
        {},
        settled=settled,
        per_job=True,
    )
    linked = _linked_sessions(db, direct, selected)
    visible = {number: claimants for number, claimants in linked.items() if number in chosen}
    for number in chosen:
        visible.setdefault(number, [])
    usage.read(visible)
    return (*usage._figures(saving), tuple(usage.late))


def _report(db, start, end, card, source=None):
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
    settled = {job_id for (job_id,) in db.execute("SELECT job_id FROM closed_jobs")}
    names = source.names if source is not None else hub_calls.Names(db, card)
    usage = _Usage(db, names, direct, jobs, selected, rows, settled=settled, source=source)
    _add_saved(db, usage)
    usage.read(_linked_sessions(db, direct, selected))
    _add_ambiguous(db, usage)
    usage.finish()
    return {
        "from": start,
        "to": end,
        "ambiguous_calls": usage.ambiguous,
        "rows": [rows[key] for key in sorted(rows)],
    }


def scorecard(db, start, end, card=None, source=None):
    """Read work, sessions and closing rows under one snapshot.

    `source`, when set, supplies call totals from another store. The SQLite path
    keeps reading `session_totals` and `calls` on `db`.
    """
    if not hub_fields.whole(start, -(2**63)) or not hub_fields.whole(end, -(2**63)) or start >= end:
        raise HubError(400, "bad_request")
    card = card or hub_prices.load()
    if db.in_transaction:
        return _report(db, start, end, card, source)
    db.execute("BEGIN")
    try:
        return _report(db, start, end, card, source)
    finally:
        db.rollback()
