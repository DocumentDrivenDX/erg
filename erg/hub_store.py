"""Transactional usage delivery and Dispatcher work storage."""

import json
import os
import re
import shutil
import sqlite3
import sys
import threading
import uuid
from contextlib import closing, contextmanager
from pathlib import Path

from . import delivery_protocol, hub_calls, hub_fields, hub_prices
from .hub_fields import HubError

_WRITER = threading.Lock()
MIN_FREE_BYTES = 5_000_000_000
CACHE_KIB = 64 * 1024
CHECKPOINT_PAGES = 16384  # 64 MB
LAYOUT = 1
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
