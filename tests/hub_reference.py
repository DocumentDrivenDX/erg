"""The merged hub store and scorecard, kept as the reference for the narrow layout.

It stores usage in the local ledger's tables, prices every call on its own and never
deletes. Only the comparison test uses it. Keep its results unchanged.
"""

import json
import re
import shutil
import sqlite3
import threading
from collections import defaultdict, deque
from contextlib import contextmanager, nullcontext
from decimal import Decimal
from pathlib import Path

from erg import (
    call_projection,
    delivery_protocol,
    hub_fields,
    hub_prices,
    report_sqlite,
    session_usage,
    store,
)
from erg.hub_fields import HubError

TOKENS = hub_fields.MAIN_TOKENS
_WRITER = threading.Lock()
MIN_FREE_BYTES = 5_000_000_000
SCHEMA = """
CREATE TABLE IF NOT EXISTS hub_positions(
 machine TEXT PRIMARY KEY, generation INTEGER NOT NULL, delivered_through INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS hub_receipts(
 machine TEXT NOT NULL, generation INTEGER NOT NULL, batch_id TEXT NOT NULL,
 digest TEXT NOT NULL, receipt TEXT NOT NULL, PRIMARY KEY(machine,generation,batch_id)
);
CREATE TABLE IF NOT EXISTS hub_revisions(
 record_id TEXT PRIMARY KEY, generation INTEGER NOT NULL, revision INTEGER NOT NULL,
 content_hash TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS hub_review_prices(
 machine TEXT NOT NULL, uid TEXT NOT NULL, valuation TEXT NOT NULL, PRIMARY KEY(machine,uid)
);
CREATE TABLE IF NOT EXISTS hub_review_models(model TEXT PRIMARY KEY);
CREATE INDEX IF NOT EXISTS hub_calls_by_session ON llm(tool,session,uid);
CREATE INDEX IF NOT EXISTS hub_review_calls ON llm(machine,uid) WHERE model='codex-auto-review';
CREATE TABLE IF NOT EXISTS hub_jobs(
 job_id TEXT PRIMARY KEY, revision INTEGER NOT NULL, record TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS hub_reviews(
 job_id TEXT NOT NULL, round INTEGER NOT NULL, revision INTEGER NOT NULL,
 record TEXT NOT NULL, PRIMARY KEY(job_id,round)
);
CREATE INDEX IF NOT EXISTS hub_session_identity ON sessions(tool,session,parent_session);
CREATE INDEX IF NOT EXISTS hub_session_children ON sessions(tool,parent_session,session);
"""
JOB_AGENTS = tuple(hub_fields.SESSION_SHAPES)
JOB_FIELDS = set("type job_id revision agent model started_at finished_at outcome sessions".split())
REVIEW_FIELDS = set("type job_id round revision verdict reviewed_at".split())


def connect(path, initialize=True):
    """Open a thread-owned connection. Initialize once before serving requests."""
    with _WRITER if initialize else nullcontext():
        db = store.connect(str(Path(path).resolve()), initialize=initialize)
        try:
            db.execute("PRAGMA synchronous=FULL")
            if initialize:
                db.executescript(SCHEMA)
                with db:
                    _save_review_prices(db)
        except BaseException:
            db.close()
            raise
    return db


@contextmanager
def _write(db):
    with _WRITER:
        try:
            db.execute("BEGIN IMMEDIATE")
            try:
                yield
                db.commit()
            except BaseException:
                db.rollback()
                raise
        except sqlite3.Error as error:
            # SQLite error attributes were added after the minimum supported Python.
            code = getattr(error, "sqlite_errorcode", 0) & 255
            if code in (5, 6, 13) or str(error) in (
                "database is locked",
                "database table is locked",
                "database or disk is full",
            ):
                raise HubError(503, "unavailable") from None
            raise


def _check_disk(db):
    filename = db.execute("PRAGMA database_list").fetchone()[2]
    if filename and shutil.disk_usage(Path(filename).parent).free < MIN_FREE_BYTES:
        raise HubError(503, "unavailable")


def _decode_batch(raw, digest, enrollment, machine, generation):
    if len(raw) > 2 * 1024 * 1024:
        raise HubError(413, "too_large")
    try:
        value = delivery_protocol.validate_batch(raw, digest)
    except delivery_protocol.BatchItemLimitError:
        raise HubError(413, "too_large") from None
    except delivery_protocol.ProtocolError as error:
        code = "upgrade_required" if str(error) == "unsupported protocol version" else "bad_request"
        raise HubError(400, code) from None
    if (
        not hub_fields.matches(hub_fields.MACHINE_ID, enrollment)
        or not hub_fields.matches(hub_fields.MACHINE_ID, machine)
        or (value["enrollment_id"], value["installation_id"]) != (enrollment, machine)
    ):
        raise HubError(403, "forbidden")
    supplied = value["destination_generation"]
    if not re.fullmatch(r"[0-9]+", supplied) or supplied != str(generation):
        raise HubError(409, "resync_required")
    if not hub_fields.whole(generation, 1):
        raise HubError(409, "resync_required")
    return value


def _position(db, machine, generation):
    previous = db.execute(
        "SELECT generation,delivered_through FROM hub_positions WHERE machine=?", (machine,)
    ).fetchone()
    if previous and previous[0] > generation:
        raise HubError(409, "resync_required")
    return previous[1] if previous and previous[0] == generation else 0


def _revision(db, record_id):
    return db.execute(
        "SELECT generation,revision,content_hash FROM hub_revisions WHERE record_id=?",
        (record_id,),
    ).fetchone()


def _stage_usage(db, items, machine, generation):
    """Validate the entire batch before the disk guard and select revisions to write."""
    pending = {}
    for item in items:
        if "payload_json" not in item:
            raise HubError(422, "unsupported_record")
        try:
            record = delivery_protocol.reconstruct([item])
        except delivery_protocol.ProtocolError:
            raise HubError(400, "bad_request") from None
        if not isinstance(record, dict):
            raise HubError(400, "bad_request")
        event = hub_fields.validate_record(record, machine)
        record_id = record["record_id"]
        previous = pending.get(record_id)
        before = previous[0] if previous else _revision(db, record_id)
        current = (generation, record["record_revision"], record["body"]["content_hash"])
        if before and current[:2] <= before[:2]:
            if current[:2] == before[:2] and current[2] != before[2]:
                raise HubError(409, "conflict")
            continue
        original = previous[2] if previous else before
        pending[record_id] = (current, event, original)
    return pending


def _save_review_prices(db):
    """Fix each review call's price once its own parent's models are known and priced."""
    card = hub_prices.load()
    if not hub_prices.compared_with_parents(hub_prices.REVIEWER, card):
        return
    fields = ",".join(session_usage.CALL_COLS)
    for values in db.execute(
        f"SELECT {fields} FROM llm WHERE model='codex-auto-review'"
    ).fetchall():
        call = dict(zip(session_usage.CALL_COLS, values))
        models = [
            model
            for (model,) in db.execute(
                "SELECT DISTINCT p.model FROM sessions s JOIN llm p ON p.machine=s.machine "
                "AND p.tool=s.tool AND p.session=s.parent_session WHERE s.machine=? AND s.tool=? "
                "AND s.session=? AND s.parent_session<>'' AND p.model<>'codex-auto-review' "
                "ORDER BY p.model",
                (call["machine"], call["tool"], call["session"]),
            )
        ]
        db.executemany(
            "INSERT OR IGNORE INTO hub_review_models VALUES(?)", ((model,) for model in models)
        )
        price = hub_prices.review(call, models, card, complete=True)
        if price is not None:
            db.execute(
                "INSERT OR IGNORE INTO hub_review_prices VALUES(?,?,?)",
                (
                    call["machine"],
                    call["uid"],
                    json.dumps(dict(low=str(price[0]), high=str(price[1]), models=models)),
                ),
            )


def _apply_usage(db, machine, pending):
    lines = []
    for record_id, (current, event, before) in pending.items():
        db.execute("INSERT OR REPLACE INTO hub_revisions VALUES(?,?,?,?)", (record_id, *current))
        if before and before[2] == current[2]:
            continue
        if before:
            # The ordinary local ledger merges streamed fragments and session metadata.
            # An accepted hub revision is already a complete reduced observation.
            table = "llm" if event["t"] == "llm" else "sessions"
            db.execute(f"DELETE FROM {table} WHERE machine=? AND uid=?", (machine, event["uid"]))
            db.execute("DELETE FROM observations WHERE event_id=?", (record_id,))
            if event["t"] == "llm":
                db.execute(
                    "DELETE FROM hub_review_prices WHERE machine=? AND uid=?",
                    (machine, event["uid"]),
                )
        lines.append(json.dumps(event))
    if lines:
        store.ingest(db, lines, machine=machine, transaction=False)
        columns = call_projection.columns(db)
        while call_projection.project_batch(db, columns, 256):
            pass
        _save_review_prices(db)


def accept_batch(db, raw, digest, *, enrollment, machine, generation):
    """Apply one batch for a trusted sender identity and return its durable receipt."""
    value = _decode_batch(raw, digest, enrollment, machine, generation)
    batch_id, items = value["batch_id"], value["items"]
    key = (machine, generation, batch_id)
    with _write(db):
        through = _position(db, machine, generation)
        prior = db.execute(
            "SELECT digest,receipt FROM hub_receipts WHERE machine=? AND generation=? AND batch_id=?",
            key,
        ).fetchone()
        if prior:
            if prior[0] != digest:
                raise HubError(409, "conflict")
            return json.loads(prior[1])
        sequences = [item["delivery_seq"] for item in items]
        if sequences != list(range(through + 1, through + 1 + len(items))):
            raise HubError(409, "resync_required")
        pending = _stage_usage(db, items, machine, generation)
        _check_disk(db)
        _apply_usage(db, machine, pending)
        db.execute(
            "INSERT OR REPLACE INTO hub_positions VALUES(?,?,?)",
            (machine, generation, sequences[-1]),
        )
        receipt = dict(
            protocol_version=value["protocol_version"],
            batch_id=batch_id,
            batch_sha256=digest,
            enrollment_id=enrollment,
            destination_generation=str(generation),
            state="accepted",
            accepted_delivery_seqs=sequences,
            materialized_through=sequences[-1],
            projected_through=sequences[-1],
        )
        db.execute(
            "INSERT INTO hub_receipts VALUES(?,?,?,?,?)", (*key, digest, json.dumps(receipt))
        )
        return receipt


def _work_sessions(sessions):
    if not isinstance(sessions, list) or len(sessions) > 64:
        raise HubError(400, "bad_request")
    identities = set()
    for link in sessions:
        if (
            not isinstance(link, dict)
            or link.keys() != {"tool", "session"}
            or not hub_fields.session_id(link["tool"], link["session"])
        ):
            raise HubError(400, "bad_request")
        identities.add((link["tool"], link["session"]))
    if len(identities) != len(sessions):
        raise HubError(400, "bad_request")
    return [dict(tool=tool, session=session) for tool, session in sorted(identities)]


def _work_record(record):
    if (
        not isinstance(record, dict)
        or not hub_fields.matches(hub_fields.OPAQUE_ID, record.get("job_id"))
        or not hub_fields.whole(record.get("revision"), 1)
    ):
        raise HubError(400, "bad_request")
    if record.get("type") == "review":
        if (
            record.keys() != REVIEW_FIELDS
            or not hub_fields.whole(record["round"], 1)
            or record["verdict"] not in ("pass", "changes")
            or not hub_fields.whole(record["reviewed_at"], -(2**63))
        ):
            raise HubError(400, "bad_request")
        return record
    start = record.get("started_at")
    if (
        record.get("type") != "job"
        or record.keys() != JOB_FIELDS
        or record["agent"] not in JOB_AGENTS
        or not isinstance(start, int)
        or not hub_fields.whole(start, -(2**63))
        or record["outcome"] not in ("open", "finished", "failed", "cancelled")
    ):
        raise HubError(400, "bad_request")
    end = record["finished_at"]
    if record["outcome"] == "open":
        valid_end = end is None
    else:
        valid_end = hub_fields.whole(end, start)
    if not valid_end:
        raise HubError(400, "bad_request")
    return dict(
        record,
        model=hub_fields.reduce_model(record["model"]),
        sessions=_work_sessions(record["sessions"]),
    )


def _stage_work(db, record, pending):
    job_id, revision = record["job_id"], record["revision"]
    if record["type"] == "job":
        key = (job_id,)
        select = "SELECT revision,record FROM hub_jobs WHERE job_id=?"
        insert = "INSERT OR REPLACE INTO hub_jobs VALUES(?,?,?)"
    else:
        key = (job_id, record["round"])
        select = "SELECT revision,record FROM hub_reviews WHERE job_id=? AND round=?"
        insert = "INSERT OR REPLACE INTO hub_reviews VALUES(?,?,?,?)"
    if key in pending:
        old = pending[key][1]
    else:
        previous = db.execute(select, key).fetchone()
        old = json.loads(previous[1]) if previous else None
    if old is not None:
        if old["revision"] > revision:
            return "older"
        if record == old:
            return "unchanged"
        if old["revision"] == revision or (
            record["type"] == "job"
            and any(record[field] != old[field] for field in ("agent", "model", "started_at"))
        ):
            raise HubError(409, "conflict")
    pending[key] = insert, record
    return "stored"


def accept_work(db, records):
    """Apply decoded work records atomically. HTTP framing belongs to the caller."""
    if not isinstance(records, list):
        raise HubError(400, "bad_request")
    if len(records) > 500:
        raise HubError(413, "too_large")
    records = [_work_record(record) for record in records]
    counts = dict(stored=0, unchanged=0, older=0)
    with _write(db):
        pending = {}
        for record in records:
            counts[_stage_work(db, record, pending)] += 1
        if pending:
            _check_disk(db)
            for key, (insert, record) in pending.items():
                db.execute(insert, (*key, record["revision"], json.dumps(record)))
    return counts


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
            if child_key in linked:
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


def _price(db, call, card):
    if not hub_prices.compared_with_parents(call["model"], card):
        return hub_prices.value(call, card)
    saved = db.execute(
        "SELECT valuation FROM hub_review_prices WHERE machine=? AND uid=?",
        (call["machine"], call["uid"]),
    ).fetchone()
    if saved is not None:
        price = json.loads(saved[0])
        return Decimal(price["low"]), Decimal(price["high"])
    models = [model for (model,) in db.execute("SELECT model FROM hub_review_models")]
    return hub_prices.review(call, models, card, complete=False)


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


def _attribute(db, direct, linked, jobs, selected, rows, costs):
    card = hub_prices.load()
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
            else:
                for field in TOKENS:
                    row[field] += call[field]
            costs[key].add(_price(db, call, card))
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
    costs = {key: hub_prices.Total() for key in rows}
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
    ambiguous = _attribute(db, direct, linked, jobs, selected, rows, costs)
    for key, row in rows.items():
        _finish_row(row, costs[key])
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
