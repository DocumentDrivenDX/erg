"""Transactional usage delivery and Dispatcher work storage."""

import json
import math
import os
import re
import shutil
import sqlite3
import sys
import threading
import time
import uuid
from contextlib import closing, contextmanager
from pathlib import Path

from . import delivery_protocol, hub_calls, hub_fields, hub_prices, hub_scorecard
from .hub_fields import HubError

_WRITER = threading.RLock()
MIN_FREE_BYTES = 5_000_000_000
CACHE_KIB = 64 * 1024
CHECKPOINT_PAGES = 16384  # 64 MB
LAYOUT = 1
RETENTION_SECONDS = 90 * 86400
CLOCK_TOLERANCE_SECONDS = 3600
MAX_NEWEST_CALL_AGE = 7 * 86400
_TERMINAL = ("finished", "failed", "cancelled")
SCHEMA = (
    hub_calls.SCHEMA
    + """
CREATE TABLE IF NOT EXISTS computers(
 id INTEGER PRIMARY KEY, machine TEXT NOT NULL UNIQUE, generation INTEGER NOT NULL,
 delivered_through INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS receipts(
 computer INTEGER NOT NULL, generation INTEGER NOT NULL, batch_id BLOB NOT NULL,
 digest BLOB NOT NULL, first INTEGER NOT NULL, last INTEGER NOT NULL,
 PRIMARY KEY(computer,generation,batch_id)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS hub_jobs(
 job_id TEXT PRIMARY KEY, revision INTEGER NOT NULL, record TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS hub_reviews(
 job_id TEXT NOT NULL, round INTEGER NOT NULL, revision INTEGER NOT NULL,
 record TEXT NOT NULL, PRIMARY KEY(job_id,round)
);
CREATE TABLE IF NOT EXISTS hub_job_sessions(
 job_id TEXT NOT NULL, tool TEXT NOT NULL, session TEXT NOT NULL,
 PRIMARY KEY(job_id, tool, session)
);
CREATE INDEX IF NOT EXISTS hub_job_sessions_by_session ON hub_job_sessions(tool, session);
CREATE TABLE IF NOT EXISTS hub_closing(
 id INTEGER PRIMARY KEY CHECK (id=1),
 enabled INTEGER NOT NULL DEFAULT 1,
 last_run_at INTEGER,
 last_closed_groups INTEGER NOT NULL DEFAULT 0,
 last_skipped_at INTEGER,
 last_skip_reason TEXT
);
"""
)
JOB_AGENTS = tuple(hub_fields.SESSION_SHAPES)
JOB_FIELDS = set("type job_id revision agent model started_at finished_at outcome sessions".split())
REVIEW_FIELDS = set("type job_id round revision verdict reviewed_at".split())


def connect(path):
    """Open a writing connection. Writers in this process take turns through one lock."""
    path = os.path.abspath(path)
    os.close(os.open(path, os.O_CREAT | os.O_RDWR, 0o600))
    db = sqlite3.connect(path, timeout=30, check_same_thread=False)
    try:
        for setting in (
            "journal_mode=WAL",
            "synchronous=FULL",
            f"cache_size=-{CACHE_KIB}",
            f"wal_autocheckpoint={CHECKPOINT_PAGES}",
        ):
            db.execute("PRAGMA " + setting)
    except BaseException:
        db.close()
        raise
    return db


def close(db):
    with _WRITER:
        db.close()


def bounded_checkpoint(database, *, timeout_ms=250):
    """Run a short blocking TRUNCATE checkpoint on its own connection so _WRITER stays free."""
    with closing(sqlite3.connect(os.path.realpath(database), timeout=timeout_ms / 1000.0)) as db:
        db.execute(f"PRAGMA busy_timeout={int(timeout_ms)}")
        busy, frames, done = db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        return dict(busy=bool(busy), frames=frames, checkpointed=done)


def initialize(path, card=None):
    """Create the tables and bring totals and review prices in line with the price card.

    Run this once before serving requests.
    """
    with closing(connect(path)) as db, _WRITER:
        layout = db.execute("PRAGMA user_version").fetchone()[0]
        if layout != LAYOUT and db.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone():
            raise ValueError("this file does not hold a hub store of this version")
        db.executescript(SCHEMA)
        db.execute(f"PRAGMA user_version={LAYOUT}")
        with db:
            db.execute("BEGIN IMMEDIATE")
            _fill_job_sessions(db)
            moved = hub_calls.adopt_card(db, card or hub_prices.load())
    if moved:
        print("hub: price tiers moved, regrouped totals:", *sorted(moved), file=sys.stderr)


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


def _computer(db, machine, generation):
    """Return this computer's number and how far this generation was delivered."""
    row = db.execute(
        "SELECT id,generation,delivered_through FROM computers WHERE machine=?", (machine,)
    ).fetchone()
    if row is None:
        return None, 0
    if row[1] > generation:
        raise HubError(409, "resync_required")
    return row[0], row[2] if row[1] == generation else 0


def _stage_usage(db, items, machine, computer, generation):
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
        # Before the version check: a missing row would otherwise be stored as new.
        if hub_calls.closed_call(db, event):
            _add_late(db, 1, *(_token(event, field) for field in hub_fields.MAIN_TOKENS))
            continue
        record_id = record["record_id"]
        previous = pending.get(record_id)
        before = previous[0] if previous else hub_calls.previous_version(db, computer, event)
        current = (
            generation,
            record["record_revision"],
            bytes.fromhex(record["body"]["content_hash"]),
        )
        if before and current[:2] <= before[:2]:
            if current[:2] == before[:2] and current[2] != before[2]:
                raise HubError(409, "conflict")
            continue
        original = previous[2] if previous else before
        pending[record_id] = (current, event, original)
    return list(pending.values())


def _apply_usage(db, machine, computer, generation, last, pending, card):
    if computer is None:
        computer = db.execute(
            "INSERT INTO computers(machine,generation,delivered_through) VALUES(?,?,?)",
            (machine, generation, last),
        ).lastrowid
    else:
        db.execute(
            "UPDATE computers SET generation=?,delivered_through=? WHERE id=?",
            (generation, last, computer),
        )
    hub_calls.Writer(db, computer, card).apply(pending)
    return computer


def accept_batch(db, raw, digest, *, enrollment, machine, generation, card=None):
    """Apply one batch for a trusted sender identity and return its durable receipt."""
    value = _decode_batch(raw, digest, enrollment, machine, generation)
    batch_id, items = value["batch_id"], value["items"]
    sequences = [item["delivery_seq"] for item in items]
    identity, stored_digest = uuid.UUID(batch_id).bytes, bytes.fromhex(digest)
    # The digest covers everything below, so a repeated batch gets the same receipt.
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
    with _write(db):
        computer, through = _computer(db, machine, generation)
        prior = db.execute(
            "SELECT digest FROM receipts WHERE computer=? AND generation=? AND batch_id=?",
            (computer, generation, identity),
        ).fetchone()
        if prior:
            if prior[0] != stored_digest:
                raise HubError(409, "conflict")
            return receipt
        if sequences != list(range(through + 1, through + 1 + len(items))):
            raise HubError(409, "resync_required")
        pending = _stage_usage(db, items, machine, computer, generation)
        _check_disk(db)
        computer = _apply_usage(
            db, machine, computer, generation, sequences[-1], pending, card or hub_prices.load()
        )
        db.execute(
            "INSERT INTO receipts VALUES(?,?,?,?,?,?)",
            (computer, generation, identity, stored_digest, sequences[0], sequences[-1]),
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
        if record["type"] == "job" and _job_settled(db, job_id):
            raise HubError(409, "conflict")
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
                if record["type"] == "job":
                    _replace_links(db, record)
    return counts


def _replace_links(db, record):
    """Keep the session index in the same transaction as the job record."""
    db.execute("DELETE FROM hub_job_sessions WHERE job_id=?", (record["job_id"],))
    db.executemany(
        "INSERT INTO hub_job_sessions(job_id,tool,session) VALUES(?,?,?)",
        [(record["job_id"], link["tool"], link["session"]) for link in record["sessions"]],
    )


def _fill_job_sessions(db):
    """Jobs stored before the session index existed still need a link row."""
    missing = db.execute(
        "SELECT job_id,record FROM hub_jobs "
        "WHERE job_id NOT IN (SELECT job_id FROM hub_job_sessions)"
    )
    rows = []
    for job_id, raw in missing:
        record = json.loads(raw)
        sessions = record.get("sessions") if isinstance(record, dict) else None
        if not isinstance(sessions, list):
            continue
        for link in sessions:
            if not isinstance(link, dict):
                continue
            tool, session = link.get("tool"), link.get("session")
            if isinstance(tool, str) and isinstance(session, str):
                rows.append((job_id, tool, session))
    db.executemany(
        "INSERT OR IGNORE INTO hub_job_sessions(job_id,tool,session) VALUES(?,?,?)",
        rows,
    )


def _job_settled(db, job_id):
    return db.execute("SELECT 1 FROM closed_jobs WHERE job_id=?", (job_id,)).fetchone() is not None


def _chunks(values, size=500):
    items = tuple(values)
    return (items[index : index + size] for index in range(0, len(items), size))


def _in_clause(db, statement, values):
    for chunk in _chunks(values):
        marks = ",".join("?" * len(chunk))
        yield from db.execute(statement.format(marks=marks), chunk)


def _groups(db):
    """Jobs and sessions joined by links, parents or shared call keys.

    This reads every job, session and call key; status reporting uses it as the
    complete picture. Closing does not: see ``_closing_groups``, which grows the
    same groups outward only from data that can actually close.
    """
    parent = {}

    def add(node):
        parent.setdefault(node, node)

    def find(node):
        root = node
        while parent[root] != root:
            root = parent[root]
        while parent[node] != root:
            parent[node], node = root, parent[node]
        return root

    def union(left, right):
        add(left)
        add(right)
        left, right = find(left), find(right)
        if left != right:
            parent[right] = left

    sessions = {
        (tool, session): number
        for number, tool, session in db.execute("SELECT id,tool,session FROM sessions")
    }
    for (raw,) in db.execute("SELECT record FROM hub_jobs"):
        record = json.loads(raw)
        add(("j", record["job_id"]))
        for link in record["sessions"]:
            name = (link["tool"], link["session"])
            number = sessions.get(name)
            if number is not None:
                union(("j", record["job_id"]), ("s", number))
            else:
                # The session may arrive later. Jobs that name it are already one group.
                union(("j", record["job_id"]), ("n", name))
    for session, ancestor in db.execute("SELECT id,parent FROM sessions WHERE parent IS NOT NULL"):
        union(("s", session), ("s", ancestor))
    previous = None
    for key, session in db.execute("SELECT key,session FROM calls ORDER BY key"):
        if previous is not None and previous[0] == key:
            union(("s", session), ("s", previous[1]))
        else:
            add(("s", session))
        previous = key, session
    grouped = {}
    for node in list(parent):
        grouped.setdefault(find(node), []).append(node)
    groups = []
    for nodes in grouped.values():
        jobs = tuple(sorted(node[1] for node in nodes if node[0] == "j"))
        linked = tuple(sorted({node[1] for node in nodes if node[0] == "s"}))
        groups.append((jobs, linked))
    return groups


def _closing_groups(db, cutoff):
    """Groups shaped like ``_groups`` returns, grown only from what can close.

    Closing deletes a group only when every job in it is past the retention window
    and every call in it is older than ``cutoff``. Instead of reading the whole
    ledger, this walk seeds from the sessions holding calls older than ``cutoff``
    and the unsettled jobs already past it, then follows job links, session
    parents and shared call keys outward with indexed lookups. A component is
    atomic: once any walk finds an open or recent job or a call newer than
    ``cutoff`` inside it, every later walk reaching any piece of it stops too,
    so no fragment of a held group can ever be closed on its own. Returned groups
    carry the shapes ``_groups`` returns — sorted job ids and linked session
    numbers — and may still hold nothing closable; ``close_expired`` confirms each
    one with the same readiness rule the full scan feeds it. Read-only and
    snapshot-safe: one consistent view produces one set of groups.
    """
    done = set()
    dead = set()
    groups = []

    def walk(seed):
        stack = [seed]
        done.add(seed)
        claimed = {seed}
        jobs = set()
        sessions = set()
        blocked = False

        def push(node):
            if node in dead:
                # Popping it ends this walk; the group it belongs to stays shut.
                stack.append(node)
            elif node not in done:
                done.add(node)
                claimed.add(node)
                stack.append(node)

        while stack and not blocked:
            node = stack.pop()
            if node in dead:
                blocked = True
                break
            kind, value = node
            if kind == "j":
                row = db.execute("SELECT record FROM hub_jobs WHERE job_id=?", (value,)).fetchone()
                if row is None:
                    blocked = True
                else:
                    record = json.loads(row[0])
                    if _open(record, cutoff):
                        blocked = True
                    else:
                        jobs.add(value)
                        for link in record["sessions"]:
                            name = (link["tool"], link["session"])
                            found = db.execute(
                                "SELECT id FROM sessions WHERE tool=? AND session=?", name
                            ).fetchone()
                            push(("s", found[0]) if found else ("n", name))
            elif kind == "n":
                # The session may arrive later. Jobs naming it are already one group.
                for (job_id,) in db.execute(
                    "SELECT job_id FROM hub_job_sessions WHERE tool=? AND session=?", value
                ):
                    push(("j", job_id))
            else:
                if db.execute(
                    "SELECT 1 FROM calls WHERE session=? AND ts>=? LIMIT 1", (value, cutoff)
                ).fetchone():
                    blocked = True
                    continue
                sessions.add(value)
                tool, session = db.execute(
                    "SELECT tool,session FROM sessions WHERE id=?", (value,)
                ).fetchone()
                for (job_id,) in db.execute(
                    "SELECT job_id FROM hub_job_sessions WHERE tool=? AND session=?",
                    (tool, session),
                ):
                    push(("j", job_id))
                parent = db.execute("SELECT parent FROM sessions WHERE id=?", (value,)).fetchone()[
                    0
                ]
                if parent is not None:
                    push(("s", parent))
                for (child,) in db.execute("SELECT id FROM sessions WHERE parent=?", (value,)):
                    push(("s", child))
                for (other,) in db.execute(
                    "SELECT o.session FROM calls c JOIN calls o ON o.key=c.key "
                    "WHERE c.session=? AND o.session!=?",
                    (value, value),
                ):
                    push(("s", other))
        if blocked:
            # Everything this walk claimed belongs to the held group now, so a
            # later seed reaching any of it stops here instead of closing a piece.
            dead.update(claimed)
            done.difference_update(claimed)
        else:
            groups.append((tuple(sorted(jobs)), tuple(sorted(sessions))))

    # Sessions with expired calls seed their whole group; ORDER BY keeps the walk
    # deterministic and lets SQLite sort outside memory.
    for (session,) in db.execute(
        "SELECT DISTINCT session FROM calls WHERE ts<? ORDER BY session", (cutoff,)
    ):
        seed = ("s", session)
        if seed not in done and seed not in dead:
            walk(seed)
    # Groups holding nothing but old unsettled jobs still close, so settled jobs
    # never re-seed and held ones hold whatever they reach.
    for job_id, raw in db.execute(
        "SELECT job_id,record FROM hub_jobs "
        "WHERE job_id NOT IN (SELECT job_id FROM closed_jobs) ORDER BY job_id"
    ):
        node = ("j", job_id)
        if node not in done and node not in dead and not _open(json.loads(raw), cutoff):
            walk(node)
    return groups


def _open(job, cutoff):
    return (
        job["outcome"] not in _TERMINAL
        or job["finished_at"] is None
        or job["finished_at"] >= cutoff
    )


def _holds(db, job_ids, cutoff):
    records = [
        json.loads(raw)
        for (raw,) in _in_clause(
            db, "SELECT record FROM hub_jobs WHERE job_id IN ({marks})", job_ids
        )
    ]
    if len(records) != len(job_ids):
        return True
    return any(_open(job, cutoff) for job in records)


def _has_call(db, session_ids, clause, params):
    statement = "SELECT 1 FROM calls WHERE session IN ({marks})" + clause
    for chunk in _chunks(session_ids):
        marks = ",".join("?" * len(chunk))
        if db.execute(statement.format(marks=marks), (*chunk, *params)).fetchone():
            return True
    return False


def _unsettled(db, job_ids):
    if not job_ids:
        return []
    settled = {
        row[0]
        for row in _in_clause(
            db, "SELECT job_id FROM closed_jobs WHERE job_id IN ({marks})", job_ids
        )
    }
    return [job_id for job_id in job_ids if job_id not in settled]


def _ready(db, job_ids, session_ids, cutoff):
    if job_ids and _holds(db, job_ids, cutoff):
        return False
    if session_ids and _has_call(db, session_ids, " AND ts>=? LIMIT 1", (cutoff,)):
        return False
    has_calls = bool(session_ids) and _has_call(db, session_ids, " LIMIT 1", ())
    return bool(_unsettled(db, job_ids) or has_calls)


def _apply_sessions(db, statement, session_ids):
    for chunk in _chunks(session_ids):
        marks = ",".join("?" * len(chunk))
        db.execute(statement.format(marks=marks), chunk)


def _token(event, field):
    value = event.get(field)
    return value if type(value) is int else 0


def _add_late(db, calls, fresh_in, cache_read, cache_write, out):
    """Add calls dropped at this moment. Token sums are text so they can pass 2^63."""
    if not calls:
        return
    row = db.execute(
        "SELECT calls,fresh_in,cache_read,cache_write,out FROM late_calls WHERE id=1"
    ).fetchone()
    if row is None:
        db.execute(
            "INSERT INTO late_calls VALUES(1,?,?,?,?,?)",
            (calls, str(fresh_in), str(cache_read), str(cache_write), str(out)),
        )
        return
    db.execute(
        "UPDATE late_calls SET calls=?,fresh_in=?,cache_read=?,cache_write=?,out=? WHERE id=1",
        (
            row[0] + calls,
            str(int(row[1]) + fresh_in),
            str(int(row[2]) + cache_read),
            str(int(row[3]) + cache_write),
            str(int(row[4]) + out),
        ),
    )


def _settle(db, job_ids, session_ids, card):
    """Save unsettled figures, then delete the calls they came from, in this transaction.

    The free-space guard is for new data. Closing is what makes room, and a full
    disk still rolls this transaction back.
    """
    saving = tuple(sorted(_unsettled(db, job_ids)))
    figures, ambiguous, late = hub_scorecard.job_usage(db, saving, session_ids, card, job_ids)
    _add_late(db, *late)
    db.executemany("INSERT INTO closed_jobs VALUES(?,?,?,?,?,?,?,?,?,?,?,?)", figures)
    db.executemany(
        "INSERT INTO closed_ambiguous(jobs,calls) VALUES(?,?) "
        "ON CONFLICT(jobs) DO UPDATE SET calls=calls+excluded.calls",
        ambiguous,
    )
    # Review prices share the call's row number, which SQLite may reuse after deletion.
    _apply_sessions(
        db,
        "INSERT OR IGNORE INTO closed_calls(key) "
        "SELECT DISTINCT key FROM calls WHERE session IN ({marks})",
        session_ids,
    )
    _apply_sessions(
        db,
        "DELETE FROM review_prices WHERE call IN (SELECT id FROM calls WHERE session IN ({marks}))",
        session_ids,
    )
    _apply_sessions(db, "DELETE FROM calls WHERE session IN ({marks})", session_ids)
    _apply_sessions(db, "DELETE FROM session_totals WHERE session IN ({marks})", session_ids)


def _job_reaches_outside(db, job_ids, sessions):
    for (raw,) in _in_clause(db, "SELECT record FROM hub_jobs WHERE job_id IN ({marks})", job_ids):
        for link in json.loads(raw)["sessions"]:
            row = db.execute(
                "SELECT id FROM sessions WHERE tool=? AND session=?",
                (link["tool"], link["session"]),
            ).fetchone()
            if row is not None and row[0] not in sessions:
                return True
    return False


def _other_job(db, job_ids, session_ids):
    """A job stored after the group was chosen links one of its sessions."""
    known = set(job_ids)
    for chunk in _chunks(session_ids):
        marks = ",".join("?" * len(chunk))
        rows = db.execute(
            "SELECT j.job_id FROM sessions s JOIN hub_job_sessions j "
            "ON j.tool=s.tool AND j.session=s.session WHERE s.id IN ({marks})".format(marks=marks),
            chunk,
        )
        if any(job_id not in known for (job_id,) in rows):
            return True
    return False


def _named_with_other(db, job_ids):
    """Another job names a session these jobs name, even when that session has no row."""
    if not job_ids:
        return False
    known = set(job_ids)
    statement = (
        "SELECT o.job_id FROM hub_job_sessions mine JOIN hub_job_sessions o "
        "ON o.tool=mine.tool AND o.session=mine.session WHERE mine.job_id IN ({marks})"
    )
    for chunk in _chunks(job_ids):
        marks = ",".join("?" * len(chunk))
        rows = db.execute(statement.format(marks=marks), chunk)
        if any(job_id not in known for (job_id,) in rows):
            return True
    return False


def _family_outside(db, sessions):
    for chunk in _chunks(sessions):
        marks = ",".join("?" * len(chunk))
        parents = db.execute(
            f"SELECT parent FROM sessions WHERE id IN ({marks}) AND parent IS NOT NULL", chunk
        )
        if any(parent not in sessions for (parent,) in parents):
            return True
        children = db.execute(f"SELECT id FROM sessions WHERE parent IN ({marks})", chunk)
        if any(child not in sessions for (child,) in children):
            return True
    return False


def _shared_outside(db, sessions):
    for chunk in _chunks(sessions):
        marks = ",".join("?" * len(chunk))
        rows = db.execute(
            "SELECT o.session FROM calls c JOIN calls o ON o.key=c.key "
            f"WHERE c.session IN ({marks}) AND o.session!=c.session",
            chunk,
        )
        if any(session not in sessions for (session,) in rows):
            return True
    return False


def _grew(db, job_ids, session_ids):
    """True when a link, parent or shared call now reaches outside this group."""
    sessions = set(session_ids)
    return (
        _job_reaches_outside(db, job_ids, sessions)
        or _other_job(db, job_ids, session_ids)
        or _named_with_other(db, job_ids)
        or _family_outside(db, sessions)
        or _shared_outside(db, sessions)
    )


def _close_one(db, job_ids, session_ids, cutoff, card):
    """Settle this group, unless closing is off or something linked now holds it."""
    saved = False
    with _write(db):
        if (
            closing_enabled(db)
            and _ready(db, job_ids, session_ids, cutoff)
            and not _grew(db, job_ids, session_ids)
        ):
            _settle(db, job_ids, session_ids, card)
            saved = True
    return saved


@contextmanager
def _read_snapshot(db):
    """Last committed rows on their own connection. An open write on db stays invisible."""
    with _WRITER:
        filename = next(
            path for _seq, name, path in db.execute("PRAGMA database_list") if name == "main"
        )
    snap = sqlite3.connect(Path(filename).resolve().as_uri() + "?mode=ro", uri=True, timeout=30)
    try:
        snap.execute("PRAGMA query_only=ON")
        snap.execute("BEGIN")
        try:
            yield snap
        finally:
            snap.rollback()
    finally:
        snap.close()


def _read_closing_state(db):
    default = dict(
        enabled=True,
        last_run_at=None,
        last_closed_groups=0,
        last_skipped_at=None,
        last_skip_reason=None,
    )
    has_table = db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='hub_closing'"
    ).fetchone()
    if has_table is None:
        return default
    row = db.execute(
        "SELECT enabled,last_run_at,last_closed_groups,last_skipped_at,last_skip_reason "
        "FROM hub_closing WHERE id=1"
    ).fetchone()
    if row is None:
        return default
    return dict(
        enabled=bool(row[0]),
        last_run_at=row[1],
        last_closed_groups=row[2],
        last_skipped_at=row[3],
        last_skip_reason=row[4],
    )


def closing_enabled(db):
    """Whether automatic and scheduled closing are turned on (restore turns this off)."""
    return _read_closing_state(db)["enabled"]


def set_closing_enabled(db, enabled):
    """Toggle closing on or off without disturbing recorded run history."""
    value = 1 if enabled else 0
    with _write(db):
        db.execute(
            "INSERT INTO hub_closing(id,enabled) VALUES(1,?) "
            "ON CONFLICT(id) DO UPDATE SET enabled=excluded.enabled",
            (value,),
        )


def _write_skip(db, skipped_at, reason):
    db.execute(
        "INSERT INTO hub_closing(id,enabled,last_skipped_at,last_skip_reason) VALUES(1,1,?,?) "
        "ON CONFLICT(id) DO UPDATE SET "
        "last_skipped_at=excluded.last_skipped_at,last_skip_reason=excluded.last_skip_reason",
        (skipped_at, reason),
    )


def _write_run(db, now, closed):
    db.execute(
        "INSERT INTO hub_closing(id,enabled,last_run_at,last_closed_groups,"
        "last_skipped_at,last_skip_reason) VALUES(1,1,?,?,NULL,NULL) "
        "ON CONFLICT(id) DO UPDATE SET "
        "last_run_at=CASE WHEN last_run_at IS NULL OR last_run_at<excluded.last_run_at "
        "THEN excluded.last_run_at ELSE last_run_at END,"
        "last_closed_groups=excluded.last_closed_groups,"
        "last_skipped_at=NULL,last_skip_reason=NULL",
        (now, closed),
    )


def _safe_wall_seconds(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        return None
    seconds = math.floor(value)
    return seconds if hub_fields.whole(seconds, -(2**63)) else None


def _check_daily_clock(snap, *, wall, monotonic, start_wall, start_monotonic):
    """Return a skip reason if the daily task must not close at this wall time, else None."""
    state = _read_closing_state(snap)
    if not state["enabled"]:
        return "disabled"
    for reading in (wall, monotonic, start_wall, start_monotonic):
        if (
            isinstance(reading, bool)
            or not isinstance(reading, (int, float))
            or not math.isfinite(reading)
        ):
            return "clock_invalid"
    drift = wall - (start_wall + (monotonic - start_monotonic))
    if drift > CLOCK_TOLERANCE_SECONDS:
        return "clock_ahead"
    if drift < -CLOCK_TOLERANCE_SECONDS:
        return "clock_behind"
    now = _safe_wall_seconds(wall)
    if now is None:
        return "clock_invalid"
    if state["last_run_at"] is not None and now < state["last_run_at"]:
        return "clock_before_last_run"
    newest = snap.execute("SELECT MAX(ts) FROM calls WHERE ts<=?", (now,)).fetchone()[0]
    if newest is None:
        return "no_calls"
    if now - newest > MAX_NEWEST_CALL_AGE:
        return "newest_call_too_old"
    return None


def close_expired(db, now, card=None, *, stop=None):
    """Delete calls kept for more than 90 days and keep the totals of their jobs.

    One ready group is one commit. A group stays while any job is open or any call
    in it is newer than that. The scan reads a snapshot, not this connection, so a
    write that later rolls back cannot change which groups close. Only sessions
    holding expired calls and unsettled jobs past the window seed the scan, so its
    work follows what can close instead of the whole ledger. Prices use card,
    the one the running server loaded at start, not whatever file is on disk now.
    Returns how many groups were settled.
    """
    if not hub_fields.whole(now, -(2**63)):
        raise HubError(400, "bad_request")
    if card is None:
        card = hub_prices.load()
    cutoff = now - RETENTION_SECONDS
    closed = 0
    while True:
        if stop is not None and stop.is_set():
            return closed
        with _read_snapshot(db) as snap:
            if not closing_enabled(snap):
                return closed
            pending = [
                group
                for group in _closing_groups(snap, cutoff)
                if _ready(snap, group[0], group[1], cutoff)
            ]
        if not pending:
            return closed
        progressed = 0
        for job_ids, session_ids in pending:
            if stop is not None and stop.is_set():
                return closed + progressed
            progressed += _close_one(db, job_ids, session_ids, cutoff, card)
        closed += progressed
        if not progressed:
            return closed


def run_daily_closing(db, *, now, monotonic, start_wall, start_monotonic, card=None, stop=None):
    """Run one scheduled daily closing pass after checking the clock and closing switch."""
    with _read_snapshot(db) as snap:
        reason = _check_daily_clock(
            snap,
            wall=now,
            monotonic=monotonic,
            start_wall=start_wall,
            start_monotonic=start_monotonic,
        )
    if reason is not None:
        with _write(db):
            _write_skip(db, _safe_wall_seconds(now), reason)
        return dict(ran=False, closed=0, skip_reason=reason)
    wall_seconds = _safe_wall_seconds(now)
    closed = close_expired(db, wall_seconds, card, stop=stop)
    stopped = stop is not None and stop.is_set()
    if stopped and not closed:
        return dict(ran=False, closed=0, skip_reason="stopped")
    with _write(db):
        if closed:
            _write_run(db, wall_seconds, closed)
        if not closing_enabled(db):
            _write_skip(db, wall_seconds, "disabled")
            return dict(ran=bool(closed), closed=closed, skip_reason="disabled")
        if not closed:
            _write_run(db, wall_seconds, closed)
    return dict(ran=True, closed=closed, skip_reason="stopped" if stopped else None)


def _newest_call(db, session_ids, cutoff):
    best = None
    statement = (
        "SELECT c.ts,s.tool,s.session,hex(c.key) "
        "FROM calls c JOIN sessions s ON s.id=c.session "
        "WHERE c.session IN ({marks}) AND c.ts>=? "
        "ORDER BY c.ts DESC,s.tool ASC,s.session ASC,c.key ASC LIMIT 1"
    )
    for chunk in _chunks(session_ids):
        marks = ",".join("?" * len(chunk))
        row = db.execute(statement.format(marks=marks), (*chunk, cutoff)).fetchone()
        if row is None:
            continue
        candidate = (row[0], row[1], row[2], row[3].lower())
        if best is None or (
            candidate[0] > best[0] or (candidate[0] == best[0] and candidate[1:] < best[1:])
        ):
            best = candidate
    return best


def _call_bounds(db, session_ids):
    total = 0
    oldest = None
    for chunk in _chunks(session_ids):
        marks = ",".join("?" * len(chunk))
        count, minimum = db.execute(
            f"SELECT count(*),MIN(ts) FROM calls WHERE session IN ({marks})", chunk
        ).fetchone()
        total += count
        if minimum is not None and (oldest is None or minimum < oldest):
            oldest = minimum
    return total, oldest


def _primary_holder(open_jobs, recent_jobs, recent_call):
    if open_jobs:
        holder = min(open_jobs, key=lambda job: (job["started_at"], job["job_id"]))
        return dict(
            reason="open_job",
            job_id=holder["job_id"],
            outcome=holder["outcome"],
            started_at=holder["started_at"],
        )
    latest_job = None
    if recent_jobs:
        max_end = max(job["finished_at"] for job in recent_jobs)
        latest_job = min(
            (job for job in recent_jobs if job["finished_at"] == max_end),
            key=lambda job: job["job_id"],
        )
    if latest_job is not None and (
        recent_call is None or latest_job["finished_at"] >= recent_call[0]
    ):
        return dict(
            reason="recent_job",
            job_id=latest_job["job_id"],
            outcome=latest_job["outcome"],
            finished_at=latest_job["finished_at"],
        )
    assert recent_call is not None
    return dict(
        reason="recent_call",
        tool=recent_call[1],
        session=recent_call[2],
        ts=recent_call[0],
        call_key=recent_call[3],
    )


def _group_sessions(db, records, session_ids):
    names = set()
    for record in records:
        for link in record["sessions"]:
            names.add((link["tool"], link["session"]))
    for tool, session in _in_clause(
        db, "SELECT tool,session FROM sessions WHERE id IN ({marks})", session_ids
    ):
        names.add((tool, session))
    return sorted(names)


def _held_group_info(db, job_ids, session_ids, cutoff):
    unsettled = set(_unsettled(db, job_ids))
    has_calls = bool(session_ids) and _has_call(db, session_ids, " LIMIT 1", ())
    if not unsettled and not has_calls:
        return None
    records = sorted(
        (
            json.loads(raw)
            for (raw,) in _in_clause(
                db, "SELECT record FROM hub_jobs WHERE job_id IN ({marks})", job_ids
            )
        ),
        key=lambda record: record["job_id"],
    )
    open_jobs = [
        job for job in records if job["outcome"] not in _TERMINAL or job["finished_at"] is None
    ]
    recent_jobs = [
        job
        for job in records
        if job["outcome"] in _TERMINAL
        and job["finished_at"] is not None
        and job["finished_at"] >= cutoff
    ]
    recent_call = _newest_call(db, session_ids, cutoff) if session_ids else None
    if not open_jobs and not recent_jobs and recent_call is None:
        return None
    call_count, oldest_call = _call_bounds(db, session_ids) if session_ids else (0, None)
    oldest_candidates = []
    if oldest_call is not None:
        oldest_candidates.append(oldest_call)
    for job in records:
        if job["outcome"] not in _TERMINAL or job["finished_at"] is None:
            oldest_candidates.append(job["started_at"])
        elif job["job_id"] in unsettled:
            oldest_candidates.append(job["finished_at"])
    oldest_at = min(oldest_candidates) if oldest_candidates else None
    if oldest_at is None or oldest_at >= cutoff:
        return None
    sessions = _group_sessions(db, records, session_ids)
    return dict(
        jobs=list(job_ids),
        sessions=[dict(tool=tool, session=session) for tool, session in sessions],
        calls=call_count,
        oldest_at=oldest_at,
        held_by=_primary_holder(open_jobs, recent_jobs, recent_call),
    )


def _held_groups(db, now):
    cutoff = now - RETENTION_SECONDS
    held = []
    for job_ids, session_ids in _groups(db):
        info = _held_group_info(db, job_ids, session_ids, cutoff)
        if info is not None:
            held.append(info)
    held.sort(
        key=lambda item: (
            item["oldest_at"],
            item["jobs"],
            [(entry["tool"], entry["session"]) for entry in item["sessions"]],
        )
    )
    return held


def _status_snapshot(db, now):
    row = db.execute(
        "SELECT calls,fresh_in,cache_read,cache_write,out FROM late_calls WHERE id=1"
    ).fetchone()
    names = ("late_calls", "late_fresh_in", "late_cache_read", "late_cache_write", "late_out")
    late = (
        dict.fromkeys(names, 0)
        if row is None
        else dict(zip(names, (row[0], *(int(value) for value in row[1:]))))
    )
    return {
        **late,
        "closing": _read_closing_state(db),
        "held_groups": _held_groups(db, now),
    }


def status(db, now=None):
    """Late-call totals, closing state, and groups held open for more than 90 days."""
    current = math.floor(time.time()) if now is None else now
    if not hub_fields.whole(current, -(2**63)):
        raise HubError(400, "bad_request")
    if db.in_transaction:
        return _status_snapshot(db, current)
    db.execute("BEGIN")
    try:
        return _status_snapshot(db, current)
    finally:
        db.rollback()


def _open_readonly(path):
    db = sqlite3.connect(
        Path(path).resolve().as_uri() + "?mode=ro",
        uri=True,
        timeout=30,
        check_same_thread=False,
    )
    db.execute("PRAGMA query_only=ON")
    return db


class SQLiteHubStore:
    """HubStore adapter backed by the legacy single-file SQLite layout."""

    def __init__(
        self,
        database,
        *,
        card=None,
        read_cache_kib=16 * 1024,
        autocheckpoint=None,
        open_readonly=None,
    ):
        self.database = database
        self._card = card
        self._read_cache_kib = read_cache_kib
        self._autocheckpoint = autocheckpoint
        self._open_readonly = open_readonly or _open_readonly
        self._readers_lock = threading.Lock()
        self._readers = []
        self._closed = False
        self.writer = None

    def initialize(self, card=None):
        if card is not None:
            self._card = card
        initialize(self.database, self._card)
        if self.writer is None:
            self.writer = connect(self.database)
            if self._autocheckpoint is not None:
                self.writer.execute(f"PRAGMA wal_autocheckpoint={int(self._autocheckpoint)}")

    def _require_writer(self):
        if self.writer is None:
            raise RuntimeError("SQLiteHubStore is not initialized")
        return self.writer

    @contextmanager
    def readonly(self):
        with self._readers_lock:
            db = self._readers.pop() if self._readers else None
        if db is None:
            db = self._open_readonly(str(self.database))
            db.execute(f"PRAGMA cache_size=-{self._read_cache_kib}")
        broken = False
        try:
            yield db
        except sqlite3.Error:
            broken = True
            raise
        finally:
            if db.in_transaction:
                try:
                    db.rollback()
                except sqlite3.Error:
                    broken = True
            with self._readers_lock:
                keep = not broken and not self._closed
                if keep:
                    self._readers.append(db)
            if not keep:
                db.close()

    def accept_batch(self, raw, digest, *, enrollment, machine, generation, card=None):
        return accept_batch(
            self._require_writer(),
            raw,
            digest,
            enrollment=enrollment,
            machine=machine,
            generation=generation,
            card=card or self._card,
        )

    def accept_work(self, records):
        return accept_work(self._require_writer(), records)

    def delivery_status(self, machine, generation):
        with self.readonly() as db:
            row = db.execute(
                "SELECT delivered_through FROM computers WHERE machine=? AND generation=?",
                (machine, generation),
            ).fetchone()
            return row[0] if row else 0

    def scorecard(self, start, end, card=None):
        with self.readonly() as db:
            return hub_scorecard.scorecard(db, start, end, card or self._card)

    def close_expired(self, now, card=None, *, stop=None):
        return close_expired(self._require_writer(), now, card or self._card, stop=stop)

    def run_daily_closing(
        self, *, now, monotonic, start_wall, start_monotonic, card=None, stop=None
    ):
        return run_daily_closing(
            self._require_writer(),
            now=now,
            monotonic=monotonic,
            start_wall=start_wall,
            start_monotonic=start_monotonic,
            card=card or self._card,
            stop=stop,
        )

    def status(self, now=None):
        with self.readonly() as db:
            return status(db, now)

    def health(self):
        return {"status": "ok", "store": "sqlite"}

    def close(self):
        with self._readers_lock:
            self._closed = True
            readers = list(self._readers)
            self._readers.clear()
        for db in readers:
            db.close()
        if self.writer is not None:
            writer = self.writer
            self.writer = None
            close(writer)
