"""ClickHouse + SQLite hybrid HubStore implementation (ADR-005)."""

import fcntl
import hashlib
import json
import math
import os
import re
import sqlite3
import struct
import sys
import threading
import time
import uuid
import weakref
import zlib
from contextlib import contextmanager

from . import (
    delivery_protocol,
    hub_calls,
    hub_clickhouse,
    hub_fields,
    hub_meta,
    hub_prices,
    hub_scorecard,
)
from .hub_fields import HubError
from .hub_store import (
    _TERMINAL,
    CLOCK_TOLERANCE_SECONDS,
    MAX_NEWEST_CALL_AGE,
    RETENTION_SECONDS,
    _family_outside,
    _job_reaches_outside,
    _named_with_other,
    _open,
    _other_job,
    _primary_holder,
    _safe_wall_seconds,
)

_KINDS = hub_calls.KINDS
_USAGE_KINDS = hub_calls.USAGE_KINDS
_MAIN = hub_fields.MAIN_TOKENS
_SUMS = hub_calls.SUMS
MAX_UNDO_BYTES = 256 * 1024  # <= 500 32-byte keys (16 KB) + <= 500 prior CallRows (~91 KB)
MAX_ATTEMPTED_BYTES = 256 * 1024
MAX_PENDING_QUERIES = 64
_U32 = struct.Struct("<I")
_ATTEMPTED_HEAD = struct.Struct("<QII")
_ATTEMPTED_OWN = struct.Struct("<32sQQ")
_ATTEMPTED_PEER = struct.Struct("<32sI")


def _call_key(tool, uid):
    return hashlib.sha256(f"{tool}\0{uid}".encode()).digest()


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
    if (
        not re.fullmatch(r"[0-9]+", supplied)
        or supplied != str(generation)
        or not hub_fields.whole(generation, 1)
    ):
        raise HubError(409, "resync_required")
    return value


def _token_int(event, field):
    value = event.get(field)
    return value if type(value) is int else 0


def _is_counted(copy):
    return copy["usage_kind"] in (None, _USAGE_KINDS.index("observed")) or hub_prices.unknown(copy)


def _compute_apart(copies, model_names):
    counted_sessions = {c["session"] for c in copies if _is_counted(c)}
    if len(counted_sessions) > 1:
        return 1
    if any(model_names.get(c["model"]) == hub_prices.REVIEWER for c in copies):
        return 1
    if any((c.get(f) or 0) > hub_calls.LARGEST_SUMMED for c in copies for f in _SUMS):
        return 1
    return 0


def _row_to_copy(row):
    return dict(
        call_key=row.call_key,
        computer=row.computer,
        generation=row.generation,
        revision=row.revision,
        content_hash=row.content_hash,
        session=row.session,
        ts=row.ts,
        model=row.model,
        kind=row.kind,
        usage_kind=row.usage_kind,
        fresh_in=row.fresh_in,
        cache_read=row.cache_read,
        cache_write=row.cache_write,
        out=row.out,
        reasoning=row.reasoning,
        cache_write_5m=row.cache_write_5m,
        cache_write_1h=row.cache_write_1h,
        apart=row.apart,
    )


def _latest_row(rows):
    return max(rows, key=lambda r: (r.generation, r.revision, r.ver), default=None)


def _pack_blob(raw, max_bytes):
    if len(raw) > max_bytes:
        raise HubError(413, "too_large")
    compressed = zlib.compress(raw, level=1)
    return b"\x01" + compressed if len(compressed) < len(raw) else b"\x00" + raw


def _unpack_blob(blob, max_bytes):
    if not isinstance(blob, (bytes, bytearray, memoryview)) or not blob:
        raise ValueError("corrupt pending batch payload")
    raw_bytes = bytes(blob)
    flag, body = raw_bytes[0], raw_bytes[1:]
    if flag == 0:
        if len(body) > max_bytes:
            raise ValueError("pending batch exceeds size bound")
        return body
    if flag == 1:
        dec = zlib.decompressobj()
        raw = dec.decompress(body, max_bytes + 1)
        if len(raw) > max_bytes or dec.unconsumed_tail:
            raise ValueError("pending batch exceeds size bound")
        raw += dec.flush(max_bytes + 1 - len(raw))
        if len(raw) > max_bytes or not dec.eof:
            raise ValueError("pending batch exceeds size bound")
        return raw
    raise ValueError("invalid pending batch encoding")


def _pack_pending_raw(raw):
    return _pack_blob(raw, delivery_protocol.MAX_BATCH)


def _unpack_pending_raw(blob):
    return _unpack_blob(blob, delivery_protocol.MAX_BATCH)


def _encode_undo(keys, prior_rows):
    parts = [_U32.pack(len(keys)), *keys, hub_clickhouse.encode_calls(prior_rows)]
    return _pack_blob(b"".join(parts), MAX_UNDO_BYTES)


def _decode_undo(blob):
    raw = _unpack_blob(blob, MAX_UNDO_BYTES)
    if len(raw) < _U32.size:
        raise ValueError("truncated pending undo header")
    count = _U32.unpack_from(raw, 0)[0]
    key_end = _U32.size + count * 32
    if key_end > len(raw):
        raise ValueError("truncated pending undo keys")
    keys = [raw[_U32.size + i * 32 : _U32.size + (i + 1) * 32] for i in range(count)]
    prior_rows = hub_clickhouse.decode_calls(raw[key_end:])
    return keys, prior_rows


def _build_undo(live_keys, computer, ch_copies):
    keys = list(dict.fromkeys(live_keys))
    prior_rows = []
    for key in keys:
        mine = _latest_row(r for r in ch_copies.get(key, ()) if r.computer == computer)
        if mine is not None:
            prior_rows.append(mine)
    return _encode_undo(keys, prior_rows)


def _new_query_id():
    return f"erg-hub-{uuid.uuid4().hex}"


def _encode_attempted(max_ver, own_locs, peer_keys):
    parts = [_ATTEMPTED_HEAD.pack(max_ver, len(own_locs), len(peer_keys))]
    parts.extend(_ATTEMPTED_OWN.pack(key, session, ts) for key, session, ts in own_locs)
    parts.extend(_ATTEMPTED_PEER.pack(key, peer_comp) for key, peer_comp in peer_keys)
    return _pack_blob(b"".join(parts), MAX_ATTEMPTED_BYTES)


def _decode_attempted(blob):
    if not blob:
        return 0, [], []
    raw = _unpack_blob(blob, MAX_ATTEMPTED_BYTES)
    if len(raw) < _ATTEMPTED_HEAD.size:
        raise ValueError("truncated pending attempted header")
    max_ver, own_count, peer_count = _ATTEMPTED_HEAD.unpack_from(raw, 0)
    own_end = _ATTEMPTED_HEAD.size + own_count * _ATTEMPTED_OWN.size
    peer_end = own_end + peer_count * _ATTEMPTED_PEER.size
    if peer_end != len(raw):
        raise ValueError("corrupt pending attempted locations")
    own_locs = [
        _ATTEMPTED_OWN.unpack_from(raw, _ATTEMPTED_HEAD.size + i * _ATTEMPTED_OWN.size)
        for i in range(own_count)
    ]
    peer_keys = [
        _ATTEMPTED_PEER.unpack_from(raw, own_end + i * _ATTEMPTED_PEER.size)
        for i in range(peer_count)
    ]
    return max_ver, own_locs, peer_keys


def _merge_attempted(prev_blob, computer, ch_rows):
    max_ver, prev_own, prev_peers = _decode_attempted(prev_blob)
    own_by_loc = {
        (key, session, hub_clickhouse.partition_key(ts)): (key, session, ts)
        for key, session, ts in prev_own
    }
    peers = set(prev_peers)
    for row in ch_rows:
        if row.ver > max_ver:
            max_ver = row.ver
        if row.computer == computer:
            loc = (row.call_key, row.session, hub_clickhouse.partition_key(row.ts))
            own_by_loc.setdefault(loc, (row.call_key, row.session, row.ts))
        else:
            peers.add((row.call_key, row.computer))
    return _encode_attempted(max_ver, list(own_by_loc.values()), sorted(peers))


def _tombstone_row(call_key, computer, session, ts):
    return hub_clickhouse.CallRow(
        call_key=call_key,
        computer=computer,
        generation=0,
        revision=0,
        ver=0,
        content_hash=b"\x00" * 32,
        session=session,
        ts=ts,
        model=0,
        kind=None,
        usage_kind=None,
        fresh_in=None,
        cache_read=None,
        cache_write=None,
        out=None,
        reasoning=None,
        cache_write_5m=None,
        cache_write_1h=None,
        apart=0,
        is_deleted=1,
    )


def _build_discard_rows(
    computer,
    undo_keys,
    prior_rows,
    closed,
    id_to_model,
    ch_copies,
    max_attempted_ver,
    attempted_own,
    attempted_peers,
):
    prior_by_key = {r.call_key: r for r in prior_rows}
    own_by_key = {}
    for key, session, ts in attempted_own:
        own_by_key.setdefault(key, {})[session, hub_clickhouse.partition_key(ts)] = (session, ts)
    peers_by_key = {}
    for key, peer_comp in attempted_peers:
        peers_by_key.setdefault(key, set()).add(peer_comp)

    all_keys = list(dict.fromkeys([*undo_keys, *own_by_key.keys(), *peers_by_key.keys()]))
    ch_rows = []
    max_ver = max_attempted_ver
    for key in all_keys:
        existing = list(ch_copies.get(key, ()))
        for existing_row in existing:
            if existing_row.ver > max_ver:
                max_ver = existing_row.ver
        mine_rows = [r for r in existing if r.computer == computer]
        peers_by_comp = {}
        for existing_row in existing:
            if existing_row.computer != computer:
                prev = peers_by_comp.get(existing_row.computer)
                if prev is None or (
                    existing_row.generation,
                    existing_row.revision,
                    existing_row.ver,
                ) > (prev.generation, prev.revision, prev.ver):
                    peers_by_comp[existing_row.computer] = existing_row
        peer_rows = list(peers_by_comp.values())
        prior = None if key in closed else prior_by_key.get(key)
        att_own = own_by_key.get(key, {})
        att_peers = peers_by_key.get(key, set())
        tombstone_pks = set()
        target_pk = (
            None if prior is None else (prior.session, hub_clickhouse.partition_key(prior.ts))
        )
        for old_row in mine_rows:
            old_pk = (old_row.session, hub_clickhouse.partition_key(old_row.ts))
            if target_pk is None or old_pk != target_pk:
                ch_rows.append(old_row._replace(is_deleted=1))
                tombstone_pks.add(old_pk)
        for pk, (sess, ts) in att_own.items():
            if (target_pk is None or pk != target_pk) and pk not in tombstone_pks:
                ch_rows.append(_tombstone_row(key, computer, sess, ts))
                tombstone_pks.add(pk)

        all_live = peer_rows if prior is None else [*peer_rows, prior]
        expected_apart = _compute_apart([_row_to_copy(r) for r in all_live], id_to_model)
        if prior is not None:
            matches_prior = (
                not tombstone_pks
                and len(mine_rows) == 1
                and mine_rows[0]._replace(ver=prior.ver, apart=expected_apart, is_deleted=0)
                == prior._replace(apart=expected_apart, is_deleted=0)
                and mine_rows[0].apart == expected_apart
            )
            needs_prior_fence = target_pk in att_own and any(
                (r.session, hub_clickhouse.partition_key(r.ts)) == target_pk
                and r.ver <= max_attempted_ver
                for r in mine_rows
            )
            if not matches_prior or needs_prior_fence:
                ch_rows.append(prior._replace(apart=expected_apart, is_deleted=0))
        for peer in peer_rows:
            if peer.apart != expected_apart or (
                peer.computer in att_peers and peer.ver <= max_attempted_ver
            ):
                ch_rows.append(peer._replace(apart=expected_apart, is_deleted=0))
    return ch_rows, max_ver


_PAIR_LOCKS = weakref.WeakValueDictionary()
_PAIR_LOCKS_GUARD = threading.Lock()


def _backend_pair_key(meta_path, ch_client):
    meta_key = os.path.realpath(os.fspath(meta_path))
    host = getattr(ch_client, "host", None)
    port = getattr(ch_client, "port", None)
    database = getattr(ch_client, "database", "")
    table = getattr(ch_client, "table", "")
    if host is not None and port is not None:
        ch_key = ("http", str(host), int(port), str(database), str(table))
    else:
        ch_key = ("obj", id(ch_client), str(database), str(table))
    return meta_key, ch_key


class _PairLock:
    """Process-local + cross-process lock serializing batches per (meta.db, ClickHouse)."""

    def __init__(self, lock_path):
        self._lock_path = lock_path
        self._thread_lock = threading.RLock()
        self._depth = 0
        self._fd = None

    @contextmanager
    def acquire(self):
        with self._thread_lock:
            if self._depth == 0:
                fd = os.open(self._lock_path, os.O_CREAT | os.O_RDWR, 0o600)
                deadline = time.monotonic() + 30.0
                while True:
                    try:
                        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        break
                    except BlockingIOError:
                        if time.monotonic() >= deadline:
                            os.close(fd)
                            raise HubError(503, "unavailable") from None
                        time.sleep(0.005)
                self._fd = fd
            self._depth += 1
            try:
                yield
            finally:
                self._depth -= 1
                if self._depth == 0 and self._fd is not None:
                    fd = self._fd
                    self._fd = None
                    try:
                        fcntl.flock(fd, fcntl.LOCK_UN)
                    finally:
                        os.close(fd)


def _get_pair_lock(meta_path, ch_client):
    key = _backend_pair_key(meta_path, ch_client)
    lock_path = key[0] + ".ingest.lock"
    with _PAIR_LOCKS_GUARD:
        lock = _PAIR_LOCKS.get(key)
        if lock is None:
            lock = _PairLock(lock_path)
            _PAIR_LOCKS[key] = lock
        return lock


class _CardNames:
    """Model and computer maps for ranking, without the session_totals tier latch."""

    def __init__(self, db, card):
        self.card = card
        self.models = dict(db.execute("SELECT id,name FROM models"))
        self.computers = dict(db.execute("SELECT id,machine FROM computers"))

    ranked = hub_calls.Names.ranked
    group = hub_calls.Names.group


def _named_copy(row, models):
    copy = _row_to_copy(row)
    copy["model_id"] = row.model
    copy["model"] = models[row.model]
    copy["call_key"] = row.call_key
    return copy


def _tier_sql(models, card):
    prompt = (
        "ifNull(fresh_in,toUInt64(0))+ifNull(cache_read,toUInt64(0))"
        "+ifNull(cache_write,toUInt64(0))"
    )
    arms = []
    for mid, name in sorted(models.items()):
        thresholds = hub_prices.thresholds(name, card)
        if not thresholds:
            continue
        steps = "+".join(f"({prompt}>{_sql_num(threshold)})" for threshold in thresholds)
        arms.append(f"model={int(mid)},{steps}")
    if not arms:
        return "toUInt8(0)"
    return "multiIf(" + ",".join(arms) + ",0)"


def _sql_num(value):
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    if isinstance(value, int):
        return str(value)
    return repr(value)


def _apart0_sql(database, table, sessions, models, computers, card):
    """FINAL aggregate of ordinary copies, one winning row per call, then by price group."""
    marks = ",".join(str(int(session)) for session in sessions)
    order = sorted(computers.items(), key=lambda item: item[1])
    if order:
        ids = ",".join(str(int(cid)) for cid, _name in order)
        ranks = ",".join(str(index) for index in range(len(order)))
        rank = f"transform(computer,[{ids}],[{ranks}],toUInt32(1000000))"
    else:
        rank = "toUInt32(0)"
    if models:
        known = " AND model IN (" + ",".join(str(int(mid)) for mid in models) + ")"
    else:
        known = " AND 0"
    counted = (
        "usage_kind IS NULL OR usage_kind=0 OR fresh_in IS NULL OR cache_read IS NULL "
        "OR cache_write IS NULL OR out IS NULL"
    )
    unknown = "fresh_in IS NULL OR cache_read IS NULL OR cache_write IS NULL OR out IS NULL"
    split_ok = (
        "cache_write_5m IS NOT NULL AND cache_write_1h IS NOT NULL "
        "AND cache_write_5m+cache_write_1h=cache_write"
    )
    score = f"tuple(isNotNull(out),ifNull(out,toUInt64(0)),ts,toInt64(1000000)-toInt64({rank}))"
    zero = "toUInt64(0)"
    return (
        "SELECT session,model,price_group,count() AS calls,"
        f"sum(if(unknown,{zero},ifNull(fresh_in,{zero}))) AS fresh_in,"
        f"sum(if(unknown,{zero},ifNull(cache_read,{zero}))) AS cache_read,"
        f"sum(if(unknown,{zero},ifNull(cache_write,{zero}))) AS cache_write,"
        f"sum(if(unknown,{zero},ifNull(out,{zero}))) AS out,"
        f"sum(if(unknown OR NOT split_ok,{zero},ifNull(cache_write_5m,{zero}))) AS cache_write_5m,"
        f"sum(if(unknown OR NOT split_ok,{zero},ifNull(cache_write_1h,{zero}))) AS cache_write_1h "
        "FROM ("
        "SELECT session,model,"
        f"if({unknown},toInt32(-1),toInt32({_tier_sql(models, card)}*4+"
        f"(ifNull(cache_read,{zero})>0)*2+(ifNull(cache_write,{zero})>0))) AS price_group,"
        "fresh_in,cache_read,cache_write,out,cache_write_5m,cache_write_1h,"
        f"({unknown}) AS unknown,({split_ok}) AS split_ok "
        "FROM ("
        "SELECT argMax(session,sk) AS session,argMax(model,sk) AS model,"
        "argMax(fresh_in,sk) AS fresh_in,argMax(cache_read,sk) AS cache_read,"
        "argMax(cache_write,sk) AS cache_write,argMax(out,sk) AS out,"
        "argMax(cache_write_5m,sk) AS cache_write_5m,argMax(cache_write_1h,sk) AS cache_write_1h "
        "FROM ("
        "SELECT call_key,session,model,fresh_in,cache_read,cache_write,out,"
        f"cache_write_5m,cache_write_1h,{score} AS sk "
        f"FROM {database}.{table} FINAL "
        f"WHERE is_deleted=0 AND apart=0 AND session IN ({marks}){known} AND ({counted})"
        ") GROUP BY call_key"
        ") "
        ") GROUP BY session,model,price_group ORDER BY session,model,price_group"
    )


def _apart0_groups(rows, sessions, models, computers, card):
    """Same groups as `_apart0_sql`, from already-merged FINAL rows."""
    wanted = {int(session) for session in sessions}
    by_key = {}
    for row in rows:
        if row.is_deleted or row.apart or row.session not in wanted or row.model not in models:
            continue
        copy = _named_copy(row, models)
        if not _is_counted(copy):
            continue
        by_key.setdefault(row.call_key, []).append(copy)
    names = _CardNames.__new__(_CardNames)
    names.card = card
    names.models = models
    names.computers = computers
    totals = {}
    for copies in by_key.values():
        ranked = names.ranked(copies)
        if not ranked:
            continue
        best = ranked[0]
        group, sums = names.group(best)
        slot = totals.setdefault(
            (best["session"], best["model_id"], group), [0, *([0] * len(sums))]
        )
        slot[0] += 1
        for index, amount in enumerate(sums):
            slot[index + 1] += amount
    return [(*key, *sums) for key, sums in sorted(totals.items())]


def _copies_where(database, table, sessions, apart_only):
    marks = ",".join(str(int(session)) for session in sessions)
    apart = " AND apart=1" if apart_only else ""
    return (
        f"call_key IN (SELECT DISTINCT call_key FROM {database}.{table} FINAL "
        f"WHERE session IN ({marks}){apart} AND is_deleted=0)"
    )


class _HybridCalls:
    """ClickHouse FINAL reads for one meta.db snapshot."""

    def __init__(self, ch, db, card):
        self.ch = ch
        self.db = db
        self.card = card
        self.names = _CardNames(db, card)
        self._bucket = {}

    def alone_totals(self, sessions):
        if not sessions:
            return []
        payload = {
            "sessions": [int(session) for session in sessions],
            "models": [[int(mid), name] for mid, name in self.names.models.items()],
            "computers": [[int(cid), name] for cid, name in self.names.computers.items()],
        }
        comment = "/*erg-apart0 " + json.dumps(payload, separators=(",", ":")) + "*/"
        sql = comment + _apart0_sql(
            self.ch.database,
            self.ch.table,
            sessions,
            self.names.models,
            self.names.computers,
            self.card,
        )
        rows = self.ch.query_tsv(sql, params=hub_clickhouse.FINAL_READ_PARAMS)
        return [tuple(int(field) for field in row) for row in rows]

    def late_totals(self, sessions):
        return [row[3:8] for row in self.alone_totals(sessions)]

    def call_keys(self, sessions, apart_only):
        self._bucket = {}
        if not sessions:
            return []
        payload = {
            "sessions": [int(session) for session in sessions],
            "apart": bool(apart_only),
        }
        comment = "/*erg-copies " + json.dumps(payload, separators=(",", ":")) + "*/"
        where = comment + _copies_where(self.ch.database, self.ch.table, sessions, apart_only)
        rows = self.ch.query_calls(where)
        wanted = set(payload["sessions"])
        bucket = {}
        pairs = []
        seen = set()
        for row in rows:
            bucket.setdefault(row.call_key, []).append(_named_copy(row, self.names.models))
        self._bucket = bucket
        for key, copies in bucket.items():
            for copy in copies:
                if copy["session"] not in wanted:
                    continue
                if apart_only and copy["apart"] != 1:
                    continue
                pair = (copy["session"], key)
                if pair not in seen:
                    seen.add(pair)
                    pairs.append(pair)
        return pairs

    def copies(self, key):
        return self._bucket[key]


def _table(ch):
    return f"{ch.database}.{ch.table}"


def _unsettled(db, job_ids):
    if not job_ids:
        return []
    settled = hub_scorecard._settled_in(db, job_ids)
    return [job_id for job_id in job_ids if job_id not in settled]


def _holds(db, job_ids, cutoff):
    records = list(hub_scorecard._records_for(db, job_ids))
    if len(records) != len(job_ids):
        return True
    return any(_open(record, cutoff) for record in records)


def _tsv_int(rows):
    if not rows or rows[0][0] in ("", "\\N"):
        return None
    return int(rows[0][0])


class HybridStore:
    """HubStore combining ClickHouse calls storage with tiny SQLite meta.db."""

    def __init__(self, meta_path, ch_client, *, card=None):
        self.meta = hub_meta.MetaStore(meta_path)
        self.ch = ch_client
        self._card = card
        self._pair_lock = _get_pair_lock(meta_path, ch_client)

    def initialize(self, card=None):
        if card is not None:
            self._card = card
        self.meta.initialize()
        self.ch.ensure_schema()
        with self._pair_lock.acquire():
            with self.meta.readonly() as rdb:
                computer_ids = self.meta.pending_computers(rdb)
            for cid in computer_ids:
                self._recover_computer(cid, card=self._card, raise_on_error=False)
            self._adopt_card(self._card or hub_prices.load())
            self._sweep_closed_calls()

    def _fetch_copies(self, keys):
        by_key = {}
        unique = list(dict.fromkeys(keys))
        for start in range(0, len(unique), 500):
            chunk = unique[start : start + 500]
            in_expr = ",".join(f"toFixedString(unhex('{k.hex()}'),32)" for k in chunk)
            for row in self.ch.query_calls(f"call_key IN ({in_expr})"):
                by_key.setdefault(row.call_key, []).append(row)
        return by_key

    def _decode_items(self, items, machine):
        decoded = []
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
            decoded.append((record, event))
        return decoded

    def _preallocate_ids(self, db, machine, computer, decoded, closed, card):
        """Pin stable integer IDs in meta.db inside the caller's write transaction."""
        if computer is None:
            row = db.execute("SELECT id FROM computers WHERE machine=?", (machine,)).fetchone()
            computer = (
                row[0]
                if row is not None
                else db.execute(
                    "INSERT INTO computers(machine,generation,delivered_through) VALUES(?,0,0)",
                    (machine,),
                ).lastrowid
            )
        sessions = {}
        models = {}
        for _rec, event in decoded:
            if event["t"] == "llm":
                if _call_key(event["tool"], event["uid"]) in closed:
                    continue
                sid_key = (event["tool"], event["session"])
                if sid_key not in sessions:
                    sessions[sid_key] = self.meta.ensure_session(db, *sid_key)
                mname = event["model"]
                if mname not in models:
                    models[mname] = self.meta.ensure_model(db, mname, card)
            else:
                sid_key = (event["tool"], event["session"])
                if sid_key not in sessions:
                    sessions[sid_key] = self.meta.ensure_session(db, *sid_key)
                parent = event.get("parent_session")
                if parent:
                    pkey = (event["tool"], parent)
                    if pkey not in sessions:
                        sessions[pkey] = self.meta.ensure_session(db, *pkey)
        id_to_model = dict(db.execute("SELECT id,name FROM models"))
        return computer, sessions, models, id_to_model

    def _stage_events(self, db, decoded, computer, generation, closed, ch_copies):
        pending = {}
        late = [0, 0, 0, 0, 0]
        for record, event in decoded:
            if event["t"] == "llm":
                key = _call_key(event["tool"], event["uid"])
                if key in closed:
                    late[0] += 1
                    for idx, field in enumerate(_MAIN, 1):
                        late[idx] += _token_int(event, field)
                    continue
            record_id = record["record_id"]
            previous = pending.get(record_id)
            if previous is not None:
                before = previous[0]
            elif event["t"] == "llm":
                key = _call_key(event["tool"], event["uid"])
                mine = _latest_row(r for r in ch_copies.get(key, ()) if r.computer == computer)
                before = (mine.generation, mine.revision, mine.content_hash) if mine else None
            else:
                before = self.meta.session_version(db, computer, event["tool"], event["session"])
            current = (
                generation,
                record["record_revision"],
                bytes.fromhex(record["body"]["content_hash"]),
            )
            if before and current[:2] <= before[:2]:
                if current[:2] == before[:2] and current[2] != before[2]:
                    raise HubError(409, "conflict")
                continue
            original = previous[2] if previous is not None else before
            pending[record_id] = (current, event, original)
        return list(pending.values()), late

    def _plan_writes(self, staged, live_keys, computer, sessions, models, id_to_model, ch_copies):
        staged_calls = {}
        session_updates = []
        touched_sids = set()
        for version, event, original in staged:
            same = original is not None and original[2] == version[2]
            if event["t"] != "llm":
                sid = sessions[event["tool"], event["session"]]
                parent_name = event.get("parent_session")
                parent_id = sessions[event["tool"], parent_name] if parent_name else None
                session_updates.append((sid, version, parent_id, same))
                if not same:
                    touched_sids.add(sid)
                continue
            key = _call_key(event["tool"], event["uid"])
            staged_calls[key] = (version, event, same)

        ch_rows = []
        live_final = {}
        max_ver = 0
        for key in dict.fromkeys(live_keys):
            existing = list(ch_copies.get(key, ()))
            for row in existing:
                if row.ver > max_ver:
                    max_ver = row.ver
            mine_rows = [r for r in existing if r.computer == computer]
            latest_mine = _latest_row(mine_rows)
            peers_by_comp = {}
            for row in existing:
                if row.computer != computer:
                    prev = peers_by_comp.get(row.computer)
                    if prev is None or (row.generation, row.revision, row.ver) > (
                        prev.generation,
                        prev.revision,
                        prev.ver,
                    ):
                        peers_by_comp[row.computer] = row
            peer_rows = list(peers_by_comp.values())

            item = staged_calls.get(key)
            if item is not None:
                version, event, same = item
                if same and latest_mine is not None:
                    my_final = latest_mine._replace(generation=version[0], revision=version[1])
                else:
                    sid = sessions[event["tool"], event["session"]]
                    model_id = models[event["model"]]
                    kind = _KINDS.index(event["kind"]) if "kind" in event else None
                    ukind = (
                        _USAGE_KINDS.index(event["usage_kind"]) if "usage_kind" in event else None
                    )
                    my_final = hub_clickhouse.CallRow(
                        call_key=key,
                        computer=computer,
                        generation=version[0],
                        revision=version[1],
                        ver=0,
                        content_hash=version[2],
                        session=sid,
                        ts=event["ts"],
                        model=model_id,
                        kind=kind,
                        usage_kind=ukind,
                        fresh_in=event.get("fresh_in"),
                        cache_read=event.get("cache_read"),
                        cache_write=event.get("cache_write"),
                        out=event.get("out"),
                        reasoning=event.get("reasoning"),
                        cache_write_5m=event.get("cache_write_5m"),
                        cache_write_1h=event.get("cache_write_1h"),
                        apart=0,
                        is_deleted=0,
                    )
                emit_mine = True
                if not same:
                    for old_row in mine_rows:
                        touched_sids.add(old_row.session)
                    touched_sids.add(my_final.session)
            else:
                my_final = latest_mine
                emit_mine = False

            emit_tombstone = False
            if my_final is not None:
                live_final[key] = (my_final.content_hash, id_to_model[my_final.model])
                target_pk = (my_final.session, hub_clickhouse.partition_key(my_final.ts))
                for old_row in mine_rows:
                    old_pk = (old_row.session, hub_clickhouse.partition_key(old_row.ts))
                    if old_pk != target_pk:
                        ch_rows.append(old_row._replace(is_deleted=1))
                        emit_tombstone = True

            all_live = [*peer_rows, *([my_final] if my_final is not None else [])]
            expected_apart = _compute_apart([_row_to_copy(r) for r in all_live], id_to_model)
            if my_final is not None and (
                emit_mine or emit_tombstone or my_final.apart != expected_apart
            ):
                ch_rows.append(my_final._replace(apart=expected_apart, is_deleted=0))
            for peer in peer_rows:
                if peer.apart != expected_apart:
                    ch_rows.append(peer._replace(apart=expected_apart, is_deleted=0))

        return ch_rows, session_updates, touched_sids, live_final, max_ver

    def _prepare_batch(
        self,
        machine,
        computer,
        enrollment,
        generation,
        identity,
        stored_digest,
        sequences,
        packed_payload,
        undo_blob,
        decoded,
        closed,
        live_keys,
        ch_copies,
        staged,
        card,
        recovering,
        saved_touched_sids,
        saved_query_ids,
        saved_attempted,
    ):
        with self.meta.write() as db:
            computer, sessions, models, id_to_model = self._preallocate_ids(
                db, machine, computer, decoded, closed, card
            )
            ch_rows, session_updates, touched_sids, live_final, max_ver = self._plan_writes(
                staged, live_keys, computer, sessions, models, id_to_model, ch_copies
            )
            touched_sids |= saved_touched_sids
            query_id = None
            if ch_rows:
                has_tombstone = any(row.is_deleted == 1 for row in ch_rows)
                if has_tombstone:
                    tomb_ver = self.meta.allocate_ver(db, max_ver + 1, count=2)
                    live_ver = tomb_ver + 1
                    ch_rows = [
                        row._replace(ver=tomb_ver if row.is_deleted == 1 else live_ver)
                        for row in ch_rows
                    ]
                else:
                    write_ver = self.meta.allocate_ver(db, max_ver + 1)
                    ch_rows = [row._replace(ver=write_ver) for row in ch_rows]
                hub_clickhouse.encode_calls(ch_rows)
                query_id = _new_query_id()
                merged_qids = [*saved_query_ids, query_id]
                merged_attempted = _merge_attempted(saved_attempted, computer, ch_rows)
                self.meta.set_pending_batch(
                    db,
                    computer,
                    enrollment,
                    generation,
                    identity,
                    stored_digest,
                    sequences[0],
                    sequences[-1],
                    touched_sids,
                    packed_payload,
                    undo_blob,
                    query_ids=merged_qids,
                    attempted=merged_attempted,
                    last_error=recovering["last_error"] if recovering is not None else None,
                )
            elif recovering is not None and (
                touched_sids != saved_touched_sids or saved_query_ids != recovering["query_ids"]
            ):
                self.meta.set_pending_batch(
                    db,
                    computer,
                    enrollment,
                    generation,
                    identity,
                    stored_digest,
                    sequences[0],
                    sequences[-1],
                    touched_sids,
                    packed_payload,
                    undo_blob,
                    query_ids=saved_query_ids,
                    attempted=saved_attempted,
                    last_error=recovering["last_error"],
                )
        return (
            computer,
            id_to_model,
            ch_rows,
            session_updates,
            touched_sids,
            live_final,
            query_id,
        )

    def _invalidate_review_prices(self, db, computer, live_final):
        for key, (content_hash, model_name) in live_final.items():
            if model_name != hub_prices.REVIEWER:
                db.execute(
                    "DELETE FROM review_prices WHERE call_key=? AND computer=?", (key, computer)
                )
            else:
                db.execute(
                    "DELETE FROM review_prices WHERE call_key=? AND computer=? AND content_hash!=?",
                    (key, computer, content_hash),
                )

    def _refresh_reviews(self, db, computer, touched_sids, id_to_model, card):
        reviewer = next(
            (mid for mid, name in id_to_model.items() if name == hub_prices.REVIEWER), None
        )
        if reviewer is None or not hub_prices.compared_with_parents(hub_prices.REVIEWER, card):
            return
        targets = set(touched_sids)
        for parent in list(touched_sids):
            for (child,) in db.execute(
                "SELECT session FROM session_copies WHERE parent=? AND computer=?",
                (parent, computer),
            ):
                targets.add(child)
        for sid in targets:
            rows = self.ch.query_calls(
                f"session = {int(sid)} AND computer = {int(computer)} AND model = {int(reviewer)}"
            )
            if not rows:
                continue
            parent_row = db.execute(
                "SELECT parent FROM session_copies WHERE session=? AND computer=?", (sid, computer)
            ).fetchone()
            if not parent_row or parent_row[0] is None:
                continue
            parent_models = [
                int(cols[0])
                for cols in self.ch.query_tsv(
                    f"SELECT DISTINCT model FROM {self.ch.database}.{self.ch.table} FINAL "
                    f"WHERE session = {int(parent_row[0])} AND computer = {int(computer)} "
                    f"AND model != {int(reviewer)} AND is_deleted = 0",
                    params=hub_clickhouse.FINAL_READ_PARAMS,
                )
            ]
            db.executemany(
                "INSERT OR IGNORE INTO review_models VALUES(?)", ((m,) for m in parent_models)
            )
            names = sorted(id_to_model[m] for m in parent_models if m in id_to_model)
            for row in rows:
                saved = db.execute(
                    "SELECT content_hash FROM review_prices WHERE call_key=? AND computer=?",
                    (row.call_key, computer),
                ).fetchone()
                if saved is not None:
                    if saved[0] == row.content_hash:
                        continue
                    db.execute(
                        "DELETE FROM review_prices WHERE call_key=? AND computer=?",
                        (row.call_key, computer),
                    )
                call = dict(_row_to_copy(row), model=id_to_model[row.model])
                price = hub_prices.review(call, names, card, complete=True)
                if price is not None:
                    db.execute(
                        "INSERT INTO review_prices VALUES(?,?,?,?,?,?)",
                        (
                            row.call_key,
                            computer,
                            row.content_hash,
                            str(price[0]),
                            str(price[1]),
                            json.dumps(names),
                        ),
                    )

    def _record_pending_failure(self, computer, error):
        detail = f"{type(error).__name__}: {error}"
        print(
            f"hub: permanent pending batch failure for computer {computer}: {detail}",
            file=sys.stderr,
        )
        with self.meta.write() as db:
            self.meta.set_pending_error(db, computer, detail)

    def _recover_computer(self, computer, *, card=None, raise_on_error=True):
        try:
            with self.meta.readonly() as rdb:
                pending = self.meta.pending_batch(rdb, computer)
                if pending is None:
                    return True
                row = rdb.execute(
                    "SELECT machine FROM computers WHERE id=?", (computer,)
                ).fetchone()
                machine = row[0] if row is not None else None
            if machine is None:
                raise ValueError("pending batch references unknown computer")
            raw = _unpack_pending_raw(pending["payload"])
            digest_hex = hashlib.sha256(raw).hexdigest()
            if bytes.fromhex(digest_hex) != pending["digest"]:
                raise ValueError("pending batch digest mismatch")
            active_card = card or self._card or hub_prices.load()
            self._apply_batch_locked(
                raw,
                digest_hex,
                enrollment=pending["enrollment"],
                machine=machine,
                generation=pending["generation"],
                card=active_card,
                recovering=pending,
            )
            return True
        except HubError as error:
            if error.status == 503:
                print(
                    f"hub: pending batch recovery deferred for computer {computer}: {error}",
                    file=sys.stderr,
                )
                if raise_on_error:
                    raise
                return False
            self._record_pending_failure(computer, error)
            if raise_on_error:
                raise HubError(409, "conflict") from None
            return False
        except Exception as error:
            self._record_pending_failure(computer, error)
            if raise_on_error:
                raise HubError(409, "conflict") from None
            return False

    def _apply_batch_locked(
        self,
        raw,
        digest,
        *,
        enrollment,
        machine,
        generation,
        card,
        value=None,
        decoded=None,
        recovering=None,
    ):
        if value is None:
            value = _decode_batch(raw, digest, enrollment, machine, generation)
        if decoded is None:
            decoded = self._decode_items(value["items"], machine)
        batch_id, items = value["batch_id"], value["items"]
        sequences = [item["delivery_seq"] for item in items]
        identity, stored_digest = uuid.UUID(batch_id).bytes, bytes.fromhex(digest)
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
        already_committed = False
        with self.meta.readonly() as rdb:
            computer, through = self.meta.computer_state(rdb, machine, generation)
            if self.meta.check_receipt(rdb, computer, generation, identity, stored_digest):
                already_committed = True
            else:
                if recovering is not None:
                    if (
                        computer,
                        generation,
                        identity,
                        stored_digest,
                        sequences[0],
                        sequences[-1],
                    ) != (
                        recovering["computer"],
                        recovering["generation"],
                        recovering["batch_id"],
                        recovering["digest"],
                        recovering["first"],
                        recovering["last"],
                    ):
                        raise ValueError("pending batch metadata mismatch")
                    saved_touched_sids = set(recovering["touched_sessions"])
                else:
                    if sequences != list(range(through + 1, through + 1 + len(items))):
                        raise HubError(409, "resync_required")
                    saved_touched_sids = set()
                call_keys = [
                    _call_key(ev["tool"], ev["uid"]) for _r, ev in decoded if ev["t"] == "llm"
                ]
                closed = self.meta.closed_keys(rdb, call_keys)
                live_keys = [k for k in call_keys if k not in closed]
                ch_copies = self._fetch_copies(live_keys) if live_keys else {}
                staged, late = self._stage_events(
                    rdb, decoded, computer, generation, closed, ch_copies
                )
        if already_committed:
            if recovering is not None:
                with self.meta.write() as db:
                    self.meta.clear_pending_batch(db, computer)
            return receipt
        if recovering is None:
            self.meta.check_disk()
        packed = _pack_pending_raw(raw)
        undo_blob = (
            recovering["undo"]
            if recovering is not None
            else _build_undo(live_keys, computer, ch_copies)
        )
        saved_query_ids = list(recovering["query_ids"]) if recovering is not None else []
        saved_attempted = recovering["attempted"] if recovering is not None else b""
        if len(saved_query_ids) >= MAX_PENDING_QUERIES:
            still_active = self.ch.settle_queries(saved_query_ids)
            if still_active:
                reason = "ClickHouse pending write queries still active: " + ", ".join(still_active)
                raise HubError(503, "unavailable", reason)
            saved_query_ids = []
        computer, id_to_model, ch_rows, session_updates, touched_sids, live_final, query_id = (
            self._prepare_batch(
                machine,
                computer,
                enrollment,
                generation,
                identity,
                stored_digest,
                sequences,
                packed,
                undo_blob,
                decoded,
                closed,
                live_keys,
                ch_copies,
                staged,
                card,
                recovering,
                saved_touched_sids,
                saved_query_ids,
                saved_attempted,
            )
        )
        if ch_rows:
            self.ch.insert_calls(ch_rows, async_insert=True, query_id=query_id)
        with self.meta.write() as db:
            self.meta.ensure_computer(db, machine, generation, sequences[-1])
            self.meta.add_late(db, *late)
            self._invalidate_review_prices(db, computer, live_final)
            for sid, version, parent_id, same in session_updates:
                self.meta.upsert_session_copy(
                    db, sid, computer, version[0], version[1], version[2], parent_id, same=same
                )
            self._refresh_reviews(db, computer, touched_sids, id_to_model, card)
            self.meta.record_receipt(
                db, computer, generation, identity, stored_digest, sequences[0], sequences[-1]
            )
            self.meta.clear_pending_batch(db, computer)
        return receipt

    def accept_batch(self, raw, digest, *, enrollment, machine, generation, card=None):
        """Validate, recover any pending batch for this computer, insert, and commit receipts."""
        value = _decode_batch(raw, digest, enrollment, machine, generation)
        decoded = self._decode_items(value["items"], machine)
        active_card = card or self._card or hub_prices.load()
        with self._pair_lock.acquire():
            with self.meta.readonly() as rdb:
                row = rdb.execute("SELECT id FROM computers WHERE machine=?", (machine,)).fetchone()
                computer = row[0] if row is not None else None
                has_pending = computer is not None and self.meta.has_pending_batch(rdb, computer)
            if has_pending:
                self._recover_computer(computer, card=active_card, raise_on_error=True)
            return self._apply_batch_locked(
                raw,
                digest,
                enrollment=enrollment,
                machine=machine,
                generation=generation,
                card=active_card,
                value=value,
                decoded=decoded,
            )

    def _settle_pending_queries(self, computer, query_ids):
        if not query_ids:
            return
        try:
            still_active = self.ch.settle_queries(query_ids)
        except HubError as error:
            detail = (
                "cannot discard pending batch: ClickHouse could not confirm queries finished "
                f"({error.reason}): {', '.join(query_ids)}"
            )
            print(f"hub: {detail} (computer {computer})", file=sys.stderr)
            raise HubError(error.status, error.code, detail) from None
        if still_active:
            detail = "cannot discard pending batch: ClickHouse queries still active: " + ", ".join(
                still_active
            )
            print(f"hub: {detail} (computer {computer})", file=sys.stderr)
            raise HubError(503, "unavailable", detail)

    def discard_pending_batch(self, machine):
        """Discard a stuck pending batch for one computer and restore its prior ClickHouse state."""
        with self._pair_lock.acquire():
            with self.meta.readonly() as rdb:
                row = rdb.execute("SELECT id FROM computers WHERE machine=?", (machine,)).fetchone()
                if row is None:
                    return False
                computer = row[0]
                info = self.meta.pending_discard_info(rdb, computer)
                if info is None:
                    return False
                undo_blob, query_ids, attempted_blob = info
                undo_keys, prior_rows = _decode_undo(undo_blob)
                max_attempted_ver, attempted_own, attempted_peers = _decode_attempted(
                    attempted_blob
                )
                fetch_keys = list(
                    dict.fromkeys(
                        [
                            *undo_keys,
                            *(k for k, _s, _t in attempted_own),
                            *(k for k, _c in attempted_peers),
                        ]
                    )
                )
                closed = self.meta.closed_keys(rdb, fetch_keys)
                id_to_model = dict(rdb.execute("SELECT id,name FROM models"))
            self._settle_pending_queries(computer, query_ids)
            ch_copies = self._fetch_copies(fetch_keys) if fetch_keys else {}
            ch_rows, max_ver = _build_discard_rows(
                computer,
                undo_keys,
                prior_rows,
                closed,
                id_to_model,
                ch_copies,
                max_attempted_ver,
                attempted_own,
                attempted_peers,
            )
            if ch_rows:
                discard_qid = _new_query_id()
                with self.meta.write() as db:
                    has_tombstone = any(r.is_deleted == 1 for r in ch_rows)
                    if has_tombstone:
                        tomb_ver = self.meta.allocate_ver(db, max_ver + 1, count=2)
                        live_ver = tomb_ver + 1
                        ch_rows = [
                            r._replace(ver=tomb_ver if r.is_deleted == 1 else live_ver)
                            for r in ch_rows
                        ]
                    else:
                        write_ver = self.meta.allocate_ver(db, max_ver + 1)
                        ch_rows = [r._replace(ver=write_ver) for r in ch_rows]
                    hub_clickhouse.encode_calls(ch_rows)
                    merged_attempted = _merge_attempted(attempted_blob, computer, ch_rows)
                    self.meta.update_pending_writes(db, computer, [discard_qid], merged_attempted)
                self.ch.insert_calls(ch_rows, async_insert=True, query_id=discard_qid)
            with self.meta.write() as db:
                self.meta.clear_pending_batch(db, computer)
            return True

    def accept_work(self, records):
        return self.meta.accept_work(records)

    def delivery_status(self, machine, generation):
        return self.meta.delivery_status(machine, generation)

    def _adopt_card(self, card):
        """Move stored tier boundaries and fill review prices the new card can name.

        Ordinary call prices are computed at read time. A review price is saved once, so a
        model that gains a rate only shows up after the next startup, matching the SQLite store.
        """
        with self.meta.write() as db:
            for name, tiers in db.execute("SELECT name,tiers FROM models"):
                current = json.dumps(hub_prices.thresholds(name, card))
                if tiers != current:
                    db.execute("UPDATE models SET tiers=? WHERE name=?", (current, name))
            id_to_model = dict(db.execute("SELECT id,name FROM models"))
            reviewer = next(
                (mid for mid, name in id_to_model.items() if name == hub_prices.REVIEWER), None
            )
            if reviewer is None or not hub_prices.compared_with_parents(hub_prices.REVIEWER, card):
                return
            rows = [
                row
                for row in self.ch.query_calls(f"model = {int(reviewer)}")
                if row.model == reviewer
            ]
            by_computer = {}
            for row in rows:
                by_computer.setdefault(row.computer, set()).add(row.session)
            for computer, sessions in by_computer.items():
                self._refresh_reviews(db, computer, sessions, id_to_model, card)

    def scorecard(self, start, end, card=None):
        active = card or self._card or hub_prices.load()
        with self._pair_lock.acquire():
            with self.meta.readonly() as db:
                source = _HybridCalls(self.ch, db, active)
                return hub_scorecard.scorecard(db, start, end, active, source=source)

    def _query(self, marker, sql):
        return self.ch.query_tsv(f"/*{marker}*/" + sql)

    def _expired_sessions(self, cutoff):
        sql = (
            f"SELECT DISTINCT session FROM {_table(self.ch)} FINAL "
            f"WHERE ts < {int(cutoff)} AND is_deleted = 0 ORDER BY session"
        )
        return [int(row[0]) for row in self._query("erg-expired", sql)]

    def _shared_sessions(self, session):
        table = _table(self.ch)
        sql = (
            f"SELECT DISTINCT session FROM {table} FINAL WHERE is_deleted = 0 "
            f"AND call_key IN (SELECT DISTINCT call_key FROM {table} FINAL "
            f"WHERE session = {int(session)} AND is_deleted = 0) AND session != {int(session)}"
        )
        return [int(row[0]) for row in self._query("erg-shared", sql)]

    def _session_is_recent(self, session, cutoff):
        sql = (
            f"SELECT 1 FROM {_table(self.ch)} FINAL WHERE session = {int(session)} "
            f"AND ts >= {int(cutoff)} AND is_deleted = 0 LIMIT 1"
        )
        return bool(self._query("erg-recent", sql))

    def _has_calls(self, session_ids):
        table = _table(self.ch)
        for chunk in hub_scorecard._chunks(session_ids):
            marks = ",".join(str(int(session)) for session in chunk)
            sql = (
                f"SELECT 1 FROM {table} FINAL WHERE session IN ({marks}) AND is_deleted = 0 LIMIT 1"
            )
            if self._query("erg-any", sql):
                return True
        return False

    def _call_computers(self, session):
        sql = (
            f"SELECT DISTINCT computer FROM {_table(self.ch)} FINAL "
            f"WHERE session = {int(session)} AND is_deleted = 0"
        )
        return {int(row[0]) for row in self._query("erg-computers", sql)}

    def _keys_in(self, session_ids):
        keys = []
        table = _table(self.ch)
        for chunk in hub_scorecard._chunks(session_ids):
            marks = ",".join(str(int(session)) for session in chunk)
            sql = (
                f"SELECT DISTINCT lower(hex(call_key)) FROM {table} FINAL "
                f"WHERE session IN ({marks}) AND is_deleted = 0"
            )
            keys.extend(bytes.fromhex(row[0]) for row in self._query("erg-keys", sql))
        return keys

    def _touches_pending(self, db, session_ids, pending=None):
        computers, sessions = pending if pending is not None else self.meta.pending_touch(db)
        if not computers and not sessions:
            return False
        if sessions.intersection(session_ids):
            return True
        if not computers:
            return False
        for session in session_ids:
            copies = {
                row[0]
                for row in db.execute(
                    "SELECT computer FROM session_copies WHERE session=?", (session,)
                )
            }
            if copies & computers or self._call_computers(session) & computers:
                return True
        return False

    def _closing_groups(self, db, cutoff, pending):
        """Groups grown from expired calls and old unsettled jobs.

        A group that reaches an open job, a recent call, or a computer with an
        unresolved pending batch is left shut, including every part the walk found.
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
                    row = db.execute(
                        "SELECT record FROM hub_jobs WHERE job_id=?", (value,)
                    ).fetchone()
                    if row is None or _open(json.loads(row[0]), cutoff):
                        blocked = True
                    else:
                        jobs.add(value)
                        record = json.loads(row[0])
                        for link in record["sessions"]:
                            name = (link["tool"], link["session"])
                            found = db.execute(
                                "SELECT id FROM sessions WHERE tool=? AND session=?", name
                            ).fetchone()
                            push(("s", found[0]) if found else ("n", name))
                elif kind == "n":
                    for (job_id,) in db.execute(
                        "SELECT job_id FROM hub_job_sessions WHERE tool=? AND session=?", value
                    ):
                        push(("j", job_id))
                else:
                    if self._session_is_recent(value, cutoff) or self._touches_pending(
                        db, (value,), pending
                    ):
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
                    parent = db.execute(
                        "SELECT parent FROM sessions WHERE id=?", (value,)
                    ).fetchone()[0]
                    if parent is not None:
                        push(("s", parent))
                    for (child,) in db.execute("SELECT id FROM sessions WHERE parent=?", (value,)):
                        push(("s", child))
                    for other in self._shared_sessions(value):
                        push(("s", other))
            if blocked:
                dead.update(claimed)
                done.difference_update(claimed)
            else:
                groups.append((tuple(sorted(jobs)), tuple(sorted(sessions))))

        for session in self._expired_sessions(cutoff):
            seed = ("s", session)
            if seed not in done and seed not in dead:
                walk(seed)
        for job_id, raw in db.execute(
            "SELECT job_id,record FROM hub_jobs "
            "WHERE job_id NOT IN (SELECT job_id FROM closed_jobs) ORDER BY job_id"
        ):
            node = ("j", job_id)
            if node not in done and node not in dead and not _open(json.loads(raw), cutoff):
                walk(node)
        return groups

    def _ready(self, db, job_ids, session_ids, cutoff):
        if job_ids and _holds(db, job_ids, cutoff):
            return False
        if any(self._session_is_recent(session, cutoff) for session in session_ids):
            return False
        has_calls = bool(session_ids) and self._has_calls(session_ids)
        return bool(_unsettled(db, job_ids) or has_calls)

    def _grew(self, db, job_ids, session_ids):
        sessions = set(session_ids)
        if (
            _job_reaches_outside(db, job_ids, sessions)
            or _other_job(db, job_ids, session_ids)
            or _named_with_other(db, job_ids)
            or _family_outside(db, sessions)
        ):
            return True
        for session in session_ids:
            if any(other not in sessions for other in self._shared_sessions(session)):
                return True
        return False

    def _group_figures(self, db, job_ids, session_ids, card):
        saving = tuple(sorted(_unsettled(db, job_ids)))
        source = _HybridCalls(self.ch, db, card)
        chosen = set(session_ids)
        jobs = {job["job_id"]: job for job in hub_scorecard._records_for(db, job_ids)}
        selected = {job_id: (job["agent"], job["model"]) for job_id, job in jobs.items()}
        direct = {}
        for job_id, job in jobs.items():
            for link in job["sessions"]:
                direct.setdefault((link["tool"], link["session"]), []).append(job_id)
        usage = hub_scorecard._Usage(
            db,
            source.names,
            direct,
            jobs,
            selected,
            {},
            settled=hub_scorecard._settled_in(db, job_ids),
            per_job=True,
            source=source,
        )
        linked = hub_scorecard._linked_sessions(db, direct, selected)
        visible = {number: owners for number, owners in linked.items() if number in chosen}
        for number in chosen:
            visible.setdefault(number, [])
        usage.read(visible)
        figures, ambiguous = usage._figures(saving)
        return figures, ambiguous, tuple(usage.late)

    def _delete_sessions(self, session_ids):
        table = _table(self.ch)
        for chunk in hub_scorecard._chunks(session_ids):
            marks = ",".join(str(int(session)) for session in chunk)
            self.ch.command(
                f"DELETE FROM {table} WHERE session IN ({marks}) SETTINGS mutations_sync = 1"
            )

    def _sweep_closed_calls(self):
        """Drop ClickHouse rows whose keys were closed before a delete could finish."""
        with self.meta.readonly() as db:
            keys = [row[0] for row in db.execute("SELECT key FROM closed_calls")]
        table = _table(self.ch)
        for chunk in hub_scorecard._chunks(keys):
            listed = ",".join(f"toFixedString(unhex('{key.hex()}'),32)" for key in chunk)
            self.ch.command(
                f"DELETE FROM {table} WHERE call_key IN ({listed}) SETTINGS mutations_sync = 1"
            )

    def _close_one(self, job_ids, session_ids, cutoff, card):
        with self._pair_lock.acquire():
            with self.meta.write() as db:
                if not self.meta.closing_state(db)["enabled"]:
                    return False
                if self._touches_pending(db, session_ids):
                    return False
                if not self._ready(db, job_ids, session_ids, cutoff) or self._grew(
                    db, job_ids, session_ids
                ):
                    return False
                figures, ambiguous, late = self._group_figures(db, job_ids, session_ids, card)
                keys = self._keys_in(session_ids)
                self.meta.settle_closed_group(db, figures, ambiguous, keys, late)
            if session_ids:
                self._delete_sessions(session_ids)
        return True

    def close_expired(self, now, card=None, *, stop=None):
        """Settle groups whose calls are all older than 90 days, then delete those calls."""
        if not hub_fields.whole(now, -(2**63)):
            raise HubError(400, "bad_request")
        active = card or self._card or hub_prices.load()
        cutoff = now - RETENTION_SECONDS
        with self._pair_lock.acquire():
            self._sweep_closed_calls()
        closed = 0
        while True:
            if stop is not None and stop.is_set():
                return closed
            with self.meta.readonly() as snap:
                if not self.meta.closing_state(snap)["enabled"]:
                    return closed
                pending = self.meta.pending_touch(snap)
                groups = [
                    group
                    for group in self._closing_groups(snap, cutoff, pending)
                    if self._ready(snap, group[0], group[1], cutoff)
                ]
            if not groups:
                return closed
            progressed = 0
            for job_ids, session_ids in groups:
                if stop is not None and stop.is_set():
                    return closed + progressed
                progressed += self._close_one(job_ids, session_ids, cutoff, active)
            closed += progressed
            if not progressed:
                return closed

    def _check_daily_clock(self, snap, *, wall, monotonic, start_wall, start_monotonic):
        state = self.meta.closing_state(snap)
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
        newest = self._newest_call_ts(now)
        if newest is None:
            return "no_calls"
        if now - newest > MAX_NEWEST_CALL_AGE:
            return "newest_call_too_old"
        return None

    def _newest_call_ts(self, now):
        sql = (
            f"SELECT max(ts) FROM {_table(self.ch)} FINAL WHERE ts <= {int(now)} AND is_deleted = 0"
        )
        return _tsv_int(self._query("erg-max-ts", sql))

    def run_daily_closing(
        self, *, now, monotonic, start_wall, start_monotonic, card=None, stop=None
    ):
        """Run one scheduled closing pass after the clock and closing switch check."""
        with self.meta.readonly() as snap:
            reason = self._check_daily_clock(
                snap,
                wall=now,
                monotonic=monotonic,
                start_wall=start_wall,
                start_monotonic=start_monotonic,
            )
        if reason is not None:
            with self.meta.write() as db:
                self.meta.record_closing_skip(db, _safe_wall_seconds(now), reason)
            return dict(ran=False, closed=0, skip_reason=reason)
        wall_seconds = _safe_wall_seconds(now)
        closed = self.close_expired(wall_seconds, card, stop=stop)
        stopped = stop is not None and stop.is_set()
        if stopped and not closed:
            return dict(ran=False, closed=0, skip_reason="stopped")
        with self.meta.write() as db:
            if closed:
                self.meta.record_closing_run(db, wall_seconds, closed)
            if not self.meta.closing_state(db)["enabled"]:
                self.meta.record_closing_skip(db, wall_seconds, "disabled")
                return dict(ran=bool(closed), closed=closed, skip_reason="disabled")
            if not closed:
                self.meta.record_closing_run(db, wall_seconds, closed)
        return dict(ran=True, closed=closed, skip_reason="stopped" if stopped else None)

    def _call_bounds(self, session_ids):
        total = 0
        oldest = None
        table = _table(self.ch)
        for chunk in hub_scorecard._chunks(session_ids):
            marks = ",".join(str(int(session)) for session in chunk)
            sql = (
                f"SELECT count(), min(ts) FROM {table} FINAL "
                f"WHERE session IN ({marks}) AND is_deleted = 0"
            )
            count_text, minimum = self._query("erg-bounds", sql)[0]
            total += int(count_text)
            if minimum not in ("", "\\N") and (oldest is None or int(minimum) < oldest):
                oldest = int(minimum)
        return total, oldest

    def _newest_held_call(self, db, session_ids, cutoff):
        names = {
            sid: (tool, session)
            for sid, tool, session in db.execute("SELECT id,tool,session FROM sessions")
        }
        best = None
        table = _table(self.ch)
        for chunk in hub_scorecard._chunks(session_ids):
            marks = ",".join(str(int(session)) for session in chunk)
            sql = (
                f"SELECT ts, session, lower(hex(call_key)) FROM {table} FINAL "
                f"WHERE session IN ({marks}) AND ts >= {int(cutoff)} AND is_deleted = 0"
            )
            for ts, session, digest in self._query("erg-newest", sql):
                tool, name = names[int(session)]
                candidate = (int(ts), tool, name, digest.lower())
                if (
                    best is None
                    or candidate[0] > best[0]
                    or (candidate[0] == best[0] and candidate[1:] < best[1:])
                ):
                    best = candidate
        return best

    def _call_pairs(self):
        sql = (
            f"SELECT lower(hex(call_key)), session FROM {_table(self.ch)} FINAL "
            "WHERE is_deleted = 0"
        )
        pairs = [
            (bytes.fromhex(digest), int(session))
            for digest, session in self._query("erg-pairs", sql)
        ]
        pairs.sort()
        return pairs

    def _groups(self, db):
        """Every job and session joined by links, parents or shared call keys."""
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
            left_root, right_root = find(left), find(right)
            if left_root != right_root:
                parent[right_root] = left_root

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
                    union(("j", record["job_id"]), ("n", name))
        for session, ancestor in db.execute(
            "SELECT id,parent FROM sessions WHERE parent IS NOT NULL"
        ):
            union(("s", session), ("s", ancestor))
        previous = None
        for key, session in self._call_pairs():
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

    def _group_session_names(self, db, records, session_ids):
        names = set()
        for record in records:
            for link in record["sessions"]:
                names.add((link["tool"], link["session"]))
        for chunk in hub_scorecard._chunks(session_ids):
            marks = ",".join("?" * len(chunk))
            for tool, session in db.execute(
                f"SELECT tool,session FROM sessions WHERE id IN ({marks})", chunk
            ):
                names.add((tool, session))
        return sorted(names)

    def _held_group_info(self, db, job_ids, session_ids, cutoff):
        unsettled = set(_unsettled(db, job_ids))
        has_calls = bool(session_ids) and self._has_calls(session_ids)
        if not unsettled and not has_calls:
            return None
        records = sorted(
            hub_scorecard._records_for(db, job_ids), key=lambda record: record["job_id"]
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
        recent_call = self._newest_held_call(db, session_ids, cutoff) if session_ids else None
        if not open_jobs and not recent_jobs and recent_call is None:
            return None
        call_count, oldest_call = self._call_bounds(session_ids) if session_ids else (0, None)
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
        sessions = self._group_session_names(db, records, session_ids)
        return dict(
            jobs=list(job_ids),
            sessions=[dict(tool=tool, session=session) for tool, session in sessions],
            calls=call_count,
            oldest_at=oldest_at,
            held_by=_primary_holder(open_jobs, recent_jobs, recent_call),
        )

    def _status_snapshot(self, db, now):
        row = db.execute(
            "SELECT calls,fresh_in,cache_read,cache_write,out FROM late_calls WHERE id=1"
        ).fetchone()
        names = ("late_calls", "late_fresh_in", "late_cache_read", "late_cache_write", "late_out")
        late = (
            dict.fromkeys(names, 0)
            if row is None
            else dict(zip(names, (row[0], *(int(value) for value in row[1:]))))
        )
        cutoff = now - RETENTION_SECONDS
        held = []
        for job_ids, session_ids in self._groups(db):
            info = self._held_group_info(db, job_ids, session_ids, cutoff)
            if info is not None:
                held.append(info)
        held.sort(
            key=lambda item: (
                item["oldest_at"],
                item["jobs"],
                [(entry["tool"], entry["session"]) for entry in item["sessions"]],
            )
        )
        return {**late, "closing": self.meta.closing_state(db), "held_groups": held}

    def status(self, now=None):
        """Late-call totals, closing state, and groups held open for more than 90 days."""
        current = math.floor(time.time()) if now is None else now
        if not hub_fields.whole(current, -(2**63)):
            raise HubError(400, "bad_request")
        with self._pair_lock.acquire():
            with self.meta.readonly() as db:
                return self._status_snapshot(db, current)

    def _active_parts(self):
        """Active parts for the calls table, or None when ClickHouse does not answer."""
        try:
            rows = self.ch.query_tsv(
                "SELECT count() FROM system.parts "
                f"WHERE database = '{self.ch.database}' AND table = '{self.ch.table}' AND active"
            )
        except Exception:
            return None
        if not rows or not rows[0] or rows[0][0] in ("", "\\N"):
            return None
        try:
            return int(rows[0][0])
        except (TypeError, ValueError):
            return None

    def health(self):
        """ClickHouse ping, active part count, and meta.db pending state. Never raises."""
        try:
            reachable = bool(self.ch.ping())
        except Exception:
            reachable = False
        parts = self._active_parts() if reachable else None
        pending_count = 0
        failed = 0
        meta_ok = True
        try:
            with self.meta.readonly() as db:
                db.execute("SELECT 1").fetchone()
                pending_count, failed = self.meta.pending_summary(db)
        except (sqlite3.Error, OSError):
            meta_ok = False
        return {
            "status": "ok" if (reachable and meta_ok and pending_count == 0) else "degraded",
            "backend": "clickhouse-hybrid",
            "store": "hybrid",
            "clickhouse": {"reachable": reachable, "active_parts": parts},
            "pending_batches": pending_count,
            "failed_pending_batches": failed,
        }

    def close(self):
        self.meta.close()
        self.ch.close()
