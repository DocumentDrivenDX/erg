"""Tiny local SQLite metadata store (<20 MB) for the ClickHouse hybrid hub."""

import json
import os
import shutil
import sqlite3
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from . import hub_fields, hub_prices
from .hub_fields import HubError

META_LAYOUT = 4
CACHE_KIB = 8 * 1024
AUTOCHECKPOINT = 1000
MIN_FREE_BYTES = 5_000_000_000
JOB_AGENTS = tuple(hub_fields.SESSION_SHAPES)
JOB_FIELDS = frozenset(
    "type job_id revision agent model started_at finished_at outcome sessions".split()
)
REVIEW_FIELDS = frozenset("type job_id round revision verdict reviewed_at".split())

SCHEMA = """
CREATE TABLE IF NOT EXISTS models(
 id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE, tiers TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS sessions(
 id INTEGER PRIMARY KEY, tool TEXT NOT NULL, session TEXT NOT NULL, parent INTEGER,
 UNIQUE(tool,session)
);
CREATE INDEX IF NOT EXISTS sessions_by_parent ON sessions(parent) WHERE parent IS NOT NULL;
CREATE TABLE IF NOT EXISTS session_copies(
 session INTEGER NOT NULL, computer INTEGER NOT NULL, generation INTEGER NOT NULL,
 revision INTEGER NOT NULL, content_hash BLOB NOT NULL, parent INTEGER,
 PRIMARY KEY(session,computer)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS session_copies_by_parent ON session_copies(parent,computer)
 WHERE parent IS NOT NULL;
CREATE TABLE IF NOT EXISTS review_prices(
 call_key BLOB NOT NULL, computer INTEGER NOT NULL, content_hash BLOB NOT NULL,
 low TEXT NOT NULL, high TEXT NOT NULL, models TEXT NOT NULL,
 PRIMARY KEY(call_key,computer)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS review_models(model INTEGER PRIMARY KEY);
CREATE TABLE IF NOT EXISTS hub_state(
 id INTEGER PRIMARY KEY CHECK (id=1), next_ver INTEGER NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS pending_batches(
 computer INTEGER PRIMARY KEY,
 enrollment TEXT NOT NULL, generation INTEGER NOT NULL,
 batch_id BLOB NOT NULL, digest BLOB NOT NULL, first INTEGER NOT NULL, last INTEGER NOT NULL,
 touched_sessions TEXT NOT NULL DEFAULT '[]', payload BLOB NOT NULL,
 undo BLOB NOT NULL, query_ids TEXT NOT NULL DEFAULT '[]',
 attempted BLOB NOT NULL DEFAULT X'', last_error TEXT
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS closed_calls(key BLOB PRIMARY KEY) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS closed_jobs(
 job_id TEXT PRIMARY KEY, calls INTEGER NOT NULL,
 fresh_in TEXT NOT NULL, cache_read TEXT NOT NULL, cache_write TEXT NOT NULL, out TEXT NOT NULL,
 unknown_token_calls INTEGER NOT NULL, other_model_calls INTEGER NOT NULL,
 priced INTEGER NOT NULL, unpriced INTEGER NOT NULL, low TEXT, high TEXT
);
CREATE TABLE IF NOT EXISTS closed_ambiguous(jobs TEXT PRIMARY KEY, calls INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS late_calls(
 id INTEGER PRIMARY KEY CHECK (id=1), calls INTEGER NOT NULL,
 fresh_in TEXT NOT NULL, cache_read TEXT NOT NULL, cache_write TEXT NOT NULL, out TEXT NOT NULL
);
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
 PRIMARY KEY(job_id,tool,session)
);
CREATE INDEX IF NOT EXISTS hub_job_sessions_by_session ON hub_job_sessions(tool,session);
CREATE TABLE IF NOT EXISTS hub_closing(
 id INTEGER PRIMARY KEY CHECK (id=1), enabled INTEGER NOT NULL DEFAULT 1,
 last_run_at INTEGER, last_closed_groups INTEGER NOT NULL DEFAULT 0,
 last_skipped_at INTEGER, last_skip_reason TEXT
);
"""


def _parse_int_set(text: str) -> set:
    decoded = json.loads(text)
    if not isinstance(decoded, list) or not all(type(item) is int for item in decoded):
        raise ValueError("corrupt pending touched_sessions")
    return set(decoded)


def _parse_query_ids(text: str) -> List[str]:
    decoded = json.loads(text)
    if not isinstance(decoded, list) or not all(isinstance(item, str) for item in decoded):
        raise ValueError("corrupt pending query_ids")
    return list(decoded)


def _work_sessions(sessions):
    if not isinstance(sessions, list) or len(sessions) > 64:
        raise HubError(400, "bad_request")
    seen = set()
    for link in sessions:
        if (
            not isinstance(link, dict)
            or link.keys() != {"tool", "session"}
            or not hub_fields.session_id(link["tool"], link["session"])
        ):
            raise HubError(400, "bad_request")
        seen.add((link["tool"], link["session"]))
    if len(seen) != len(sessions):
        raise HubError(400, "bad_request")
    return [dict(tool=tool, session=session) for tool, session in sorted(seen)]


def validate_work_record(record):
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
    valid_end = end is None if record["outcome"] == "open" else hub_fields.whole(end, start)
    if not valid_end:
        raise HubError(400, "bad_request")
    return dict(
        record,
        model=hub_fields.reduce_model(record["model"]),
        sessions=_work_sessions(record["sessions"]),
    )


def connect(path):
    target = os.path.abspath(path)
    os.close(os.open(target, os.O_CREAT | os.O_RDWR, 0o600))
    db = sqlite3.connect(target, timeout=30, check_same_thread=False)
    try:
        for pragma in (
            "journal_mode=WAL",
            "synchronous=FULL",
            f"cache_size=-{CACHE_KIB}",
            f"wal_autocheckpoint={AUTOCHECKPOINT}",
        ):
            db.execute("PRAGMA " + pragma)
    except BaseException:
        db.close()
        raise
    return db


class MetaStore:
    """Transactional SQLite store for hub receipts, work, sessions, and closing state."""

    def __init__(self, path):
        self.path = os.path.abspath(path)
        self._lock = threading.RLock()
        self.db = None

    def initialize(self):
        with self._lock:
            if self.db is None:
                self.db = connect(self.path)
            layout = self.db.execute("PRAGMA user_version").fetchone()[0]
            has_tables = (
                self.db.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone() is not None
            )
            if layout != META_LAYOUT and (layout != 0 or has_tables):
                raise ValueError("this file does not hold a hub meta store of this version")
            self.db.executescript(SCHEMA)
            self.db.execute(f"PRAGMA user_version={META_LAYOUT}")

    def _writer(self):
        if self.db is None:
            raise RuntimeError("MetaStore is not initialized")
        return self.db

    @contextmanager
    def write(self):
        with self._lock:
            db = self._writer()
            try:
                db.execute("BEGIN IMMEDIATE")
                try:
                    yield db
                    db.commit()
                except BaseException:
                    db.rollback()
                    raise
            except sqlite3.Error as error:
                code = getattr(error, "sqlite_errorcode", 0) & 255
                if code in (5, 6, 13) or str(error) in (
                    "database is locked",
                    "database table is locked",
                    "database or disk is full",
                ):
                    raise HubError(503, "unavailable") from None
                raise

    @contextmanager
    def readonly(self):
        snap = sqlite3.connect(
            Path(self.path).resolve().as_uri() + "?mode=ro",
            uri=True,
            timeout=30,
            check_same_thread=False,
        )
        try:
            snap.execute("PRAGMA query_only=ON")
            snap.execute("BEGIN")
            try:
                yield snap
            finally:
                snap.rollback()
        finally:
            snap.close()

    def check_disk(self):
        if shutil.disk_usage(Path(self.path).parent).free < MIN_FREE_BYTES:
            raise HubError(503, "unavailable")

    def accept_work(self, records):
        if not isinstance(records, list):
            raise HubError(400, "bad_request")
        if len(records) > 500:
            raise HubError(413, "too_large")
        parsed = [validate_work_record(rec) for rec in records]
        counts = dict(stored=0, unchanged=0, older=0)
        with self.write() as db:
            pending = {}
            for rec in parsed:
                counts[self._stage_work(db, rec, pending)] += 1
            if pending:
                self.check_disk()
                for key, (sql, rec) in pending.items():
                    db.execute(sql, (*key, rec["revision"], json.dumps(rec)))
                    if rec["type"] == "job":
                        db.execute("DELETE FROM hub_job_sessions WHERE job_id=?", (rec["job_id"],))
                        db.executemany(
                            "INSERT INTO hub_job_sessions(job_id,tool,session) VALUES(?,?,?)",
                            [(rec["job_id"], s["tool"], s["session"]) for s in rec["sessions"]],
                        )
        return counts

    def _stage_work(self, db, rec, pending):
        job_id, revision = rec["job_id"], rec["revision"]
        if rec["type"] == "job":
            key = (job_id,)
            select = "SELECT record FROM hub_jobs WHERE job_id=?"
            insert = "INSERT OR REPLACE INTO hub_jobs VALUES(?,?,?)"
        else:
            key = (job_id, rec["round"])
            select = "SELECT record FROM hub_reviews WHERE job_id=? AND round=?"
            insert = "INSERT OR REPLACE INTO hub_reviews VALUES(?,?,?,?)"
        if key in pending:
            old = pending[key][1]
        else:
            row = db.execute(select, key).fetchone()
            old = json.loads(row[0]) if row else None
        if old is not None:
            if old["revision"] > revision:
                return "older"
            if rec == old:
                return "unchanged"
            settled = db.execute("SELECT 1 FROM closed_jobs WHERE job_id=?", (job_id,)).fetchone()
            if rec["type"] == "job" and settled is not None:
                raise HubError(409, "conflict")
            if old["revision"] == revision or (
                rec["type"] == "job"
                and any(rec[f] != old[f] for f in ("agent", "model", "started_at"))
            ):
                raise HubError(409, "conflict")
        pending[key] = (insert, rec)
        return "stored"

    def delivery_status(self, machine, generation):
        with self.readonly() as db:
            row = db.execute(
                "SELECT delivered_through FROM computers WHERE machine=? AND generation=?",
                (machine, generation),
            ).fetchone()
            return row[0] if row else 0

    def computer_state(self, db, machine, generation):
        row = db.execute(
            "SELECT id,generation,delivered_through FROM computers WHERE machine=?", (machine,)
        ).fetchone()
        if row is None:
            return None, 0
        if row[1] > generation:
            raise HubError(409, "resync_required")
        return row[0], row[2] if row[1] == generation else 0

    def check_receipt(self, db, computer, generation, batch_id_bytes, digest_bytes):
        if computer is None:
            return False
        row = db.execute(
            "SELECT digest FROM receipts WHERE computer=? AND generation=? AND batch_id=?",
            (computer, generation, batch_id_bytes),
        ).fetchone()
        if row is None:
            return False
        if row[0] != digest_bytes:
            raise HubError(409, "conflict")
        return True

    def ensure_computer(self, db, machine, generation, last_seq):
        row = db.execute("SELECT id FROM computers WHERE machine=?", (machine,)).fetchone()
        if row is None:
            return db.execute(
                "INSERT INTO computers(machine,generation,delivered_through) VALUES(?,?,?)",
                (machine, generation, last_seq),
            ).lastrowid
        db.execute(
            "UPDATE computers SET generation=?,delivered_through=? WHERE id=?",
            (generation, last_seq, row[0]),
        )
        return row[0]

    def record_receipt(self, db, computer, generation, batch_id_bytes, digest_bytes, first, last):
        db.execute(
            "INSERT INTO receipts VALUES(?,?,?,?,?,?)",
            (computer, generation, batch_id_bytes, digest_bytes, first, last),
        )

    def _pending_row_to_dict(self, row: Any) -> Dict[str, Any]:
        return dict(
            computer=row[0],
            enrollment=row[1],
            generation=row[2],
            batch_id=row[3],
            digest=row[4],
            first=row[5],
            last=row[6],
            touched_sessions=_parse_int_set(row[7]),
            payload=row[8],
            undo=row[9],
            query_ids=_parse_query_ids(row[10]),
            attempted=bytes(row[11]),
            last_error=row[12],
        )

    def pending_computers(self, db: sqlite3.Connection) -> List[int]:
        return [
            int(row[0])
            for row in db.execute("SELECT computer FROM pending_batches ORDER BY computer")
        ]

    def pending_summary(self, db: sqlite3.Connection) -> Tuple[int, int]:
        row = db.execute(
            "SELECT count(*), coalesce(sum(CASE WHEN last_error IS NOT NULL THEN 1 ELSE 0 END), 0) "
            "FROM pending_batches"
        ).fetchone()
        return (0, 0) if row is None else (int(row[0]), int(row[1]))

    def has_pending_batch(self, db: sqlite3.Connection, computer: Optional[int]) -> bool:
        if computer is None:
            return False
        return (
            db.execute("SELECT 1 FROM pending_batches WHERE computer=?", (computer,)).fetchone()
            is not None
        )

    def pending_batch(
        self, db: sqlite3.Connection, computer: Optional[int]
    ) -> Optional[Dict[str, Any]]:
        if computer is None:
            return None
        row = db.execute(
            "SELECT computer,enrollment,generation,batch_id,digest,first,last,"
            "touched_sessions,payload,undo,query_ids,attempted,last_error "
            "FROM pending_batches WHERE computer=?",
            (computer,),
        ).fetchone()
        return None if row is None else self._pending_row_to_dict(row)

    def pending_discard_info(
        self, db: sqlite3.Connection, computer: Optional[int]
    ) -> Optional[Tuple[bytes, List[str], bytes]]:
        if computer is None:
            return None
        row = db.execute(
            "SELECT undo,query_ids,attempted FROM pending_batches WHERE computer=?",
            (computer,),
        ).fetchone()
        if row is None:
            return None
        return bytes(row[0]), _parse_query_ids(row[1]), bytes(row[2])

    def set_pending_batch(
        self,
        db,
        computer,
        enrollment,
        generation,
        batch_id_bytes,
        digest_bytes,
        first,
        last,
        touched_sessions,
        payload,
        undo,
        query_ids=(),
        attempted=b"",
        last_error=None,
    ):
        encoded = json.dumps(sorted(touched_sessions))
        encoded_queries = json.dumps(list(query_ids))
        db.execute(
            "INSERT OR REPLACE INTO pending_batches VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                computer,
                enrollment,
                generation,
                batch_id_bytes,
                digest_bytes,
                first,
                last,
                encoded,
                payload,
                undo,
                encoded_queries,
                attempted,
                last_error,
            ),
        )

    def update_pending_writes(self, db, computer, query_ids, attempted):
        db.execute(
            "UPDATE pending_batches SET query_ids=?,attempted=? WHERE computer=?",
            (json.dumps(list(query_ids)), attempted, computer),
        )

    def set_pending_error(self, db, computer, error_text):
        db.execute(
            "UPDATE pending_batches SET last_error=? WHERE computer=?",
            (error_text, computer),
        )

    def clear_pending_batch(self, db, computer):
        db.execute("DELETE FROM pending_batches WHERE computer=?", (computer,))

    def allocate_ver(self, db, min_ver=1, count=1):
        if count < 1:
            raise ValueError("count must be >= 1")
        row = db.execute("SELECT next_ver FROM hub_state WHERE id=1").fetchone()
        ver = max(1 if row is None else row[0], min_ver)
        db.execute(
            "INSERT INTO hub_state(id,next_ver) VALUES(1,?) "
            "ON CONFLICT(id) DO UPDATE SET next_ver=excluded.next_ver",
            (ver + count,),
        )
        return ver

    def closed_keys(self, db, keys):
        found = set()
        items = list(dict.fromkeys(keys))
        for start in range(0, len(items), 500):
            chunk = items[start : start + 500]
            marks = ",".join("?" * len(chunk))
            for (key,) in db.execute(f"SELECT key FROM closed_calls WHERE key IN ({marks})", chunk):
                found.add(key)
        return found

    def ensure_model(self, db, name, card):
        row = db.execute("SELECT id FROM models WHERE name=?", (name,)).fetchone()
        if row is not None:
            return row[0]
        tiers = json.dumps(hub_prices.thresholds(name, card))
        return db.execute("INSERT INTO models(name,tiers) VALUES(?,?)", (name, tiers)).lastrowid

    def ensure_session(self, db, tool, session):
        row = db.execute(
            "SELECT id FROM sessions WHERE tool=? AND session=?", (tool, session)
        ).fetchone()
        if row is not None:
            return row[0]
        return db.execute(
            "INSERT INTO sessions(tool,session) VALUES(?,?)", (tool, session)
        ).lastrowid

    def session_version(self, db, computer, tool, session):
        if computer is None:
            return None
        return db.execute(
            "SELECT c.generation,c.revision,c.content_hash FROM sessions s "
            "JOIN session_copies c ON c.session=s.id WHERE s.tool=? AND s.session=? AND c.computer=?",
            (tool, session, computer),
        ).fetchone()

    def upsert_session_copy(
        self, db, session_id, computer, generation, revision, content_hash, parent_id, *, same=False
    ):
        if same:
            db.execute(
                "UPDATE session_copies SET generation=?,revision=? WHERE session=? AND computer=?",
                (generation, revision, session_id, computer),
            )
            return
        db.execute(
            "INSERT OR REPLACE INTO session_copies VALUES(?,?,?,?,?,?)",
            (session_id, computer, generation, revision, content_hash, parent_id),
        )
        parents = db.execute(
            "SELECT DISTINCT parent FROM session_copies WHERE session=? AND parent IS NOT NULL LIMIT 2",
            (session_id,),
        ).fetchall()
        db.execute(
            "UPDATE sessions SET parent=? WHERE id=?",
            (parents[0][0] if len(parents) == 1 else None, session_id),
        )

    def pending_touch(self, db):
        """Computers with an unresolved batch, and the sessions that batch already names."""
        computers = set()
        sessions = set()
        for computer, touched in db.execute(
            "SELECT computer, touched_sessions FROM pending_batches"
        ):
            computers.add(computer)
            sessions.update(_parse_int_set(touched))
        return computers, sessions

    def settle_closed_group(self, db, figures, ambiguous, keys, late):
        """Record one closed group. The caller deletes the ClickHouse rows after this commits."""
        self.add_late(db, *late)
        db.executemany("INSERT INTO closed_jobs VALUES(?,?,?,?,?,?,?,?,?,?,?,?)", figures)
        db.executemany(
            "INSERT INTO closed_ambiguous(jobs,calls) VALUES(?,?) "
            "ON CONFLICT(jobs) DO UPDATE SET calls=calls+excluded.calls",
            ambiguous,
        )
        items = list(dict.fromkeys(keys))
        for start in range(0, len(items), 500):
            chunk = items[start : start + 500]
            db.executemany(
                "INSERT OR IGNORE INTO closed_calls(key) VALUES(?)", [(key,) for key in chunk]
            )
            marks = ",".join("?" * len(chunk))
            db.execute(f"DELETE FROM review_prices WHERE call_key IN ({marks})", chunk)

    def add_late(self, db, calls, fresh_in, cache_read, cache_write, out):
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

    def closing_state(self, db):
        row = db.execute(
            "SELECT enabled,last_run_at,last_closed_groups,last_skipped_at,last_skip_reason "
            "FROM hub_closing WHERE id=1"
        ).fetchone()
        if row is None:
            return dict(
                enabled=True,
                last_run_at=None,
                last_closed_groups=0,
                last_skipped_at=None,
                last_skip_reason=None,
            )
        return dict(
            enabled=bool(row[0]),
            last_run_at=row[1],
            last_closed_groups=row[2],
            last_skipped_at=row[3],
            last_skip_reason=row[4],
        )

    def set_closing_enabled(self, enabled):
        with self.write() as db:
            db.execute(
                "INSERT INTO hub_closing(id,enabled) VALUES(1,?) "
                "ON CONFLICT(id) DO UPDATE SET enabled=excluded.enabled",
                (1 if enabled else 0,),
            )

    def record_closing_run(self, db, now, closed):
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

    def record_closing_skip(self, db, skipped_at, reason):
        db.execute(
            "INSERT INTO hub_closing(id,enabled,last_skipped_at,last_skip_reason) VALUES(1,1,?,?) "
            "ON CONFLICT(id) DO UPDATE SET "
            "last_skipped_at=excluded.last_skipped_at,last_skip_reason=excluded.last_skip_reason",
            (skipped_at, reason),
        )

    def close(self):
        with self._lock:
            if self.db is not None:
                db = self.db
                self.db = None
                db.close()
