"""Stdlib HTTP + RowBinary ClickHouse client and calls schema for the erg hub."""

import http.client
import ipaddress
import re
import struct
import threading
import urllib.parse
from datetime import datetime, timezone
from typing import Dict, List, Mapping, NamedTuple, Optional, Sequence

from .hub_fields import HubError

DATABASE = "erg_hub"
CALLS_TABLE = "calls"
DEFAULT_PORT = 18123
_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
_QUERY_ID = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_HEAD = struct.Struct("<32sIQQQ32sQQI")
_OPT_U8 = struct.Struct("<BB")
_OPT_U64 = struct.Struct("<BQ")
_U8 = struct.Struct("<B")
_U64 = struct.Struct("<Q")

CALLS_COLUMNS = (
    "call_key",
    "computer",
    "generation",
    "revision",
    "ver",
    "content_hash",
    "session",
    "ts",
    "model",
    "kind",
    "usage_kind",
    "fresh_in",
    "cache_read",
    "cache_write",
    "out",
    "reasoning",
    "cache_write_5m",
    "cache_write_1h",
    "apart",
    "is_deleted",
)

ASYNC_INSERT_PARAMS = {
    "async_insert": "1",
    "wait_for_async_insert": "1",
    "async_insert_busy_timeout_ms": "200",
    "async_insert_max_data_size": "10485760",
}
FINAL_READ_PARAMS = {"do_not_merge_across_partitions_select_final": "1"}


class CallRow(NamedTuple):
    """Exact 20-column calls record matching ClickHouse RowBinary column order."""

    call_key: bytes
    computer: int
    generation: int
    revision: int
    ver: int
    content_hash: bytes
    session: int
    ts: int
    model: int
    kind: Optional[int]
    usage_kind: Optional[int]
    fresh_in: Optional[int]
    cache_read: Optional[int]
    cache_write: Optional[int]
    out: Optional[int]
    reasoning: Optional[int]
    cache_write_5m: Optional[int]
    cache_write_1h: Optional[int]
    apart: int
    is_deleted: int = 0


def _ident(name: str) -> str:
    if not _IDENT.fullmatch(name):
        raise ValueError(f"invalid ClickHouse identifier: {name!r}")
    return name


def _backup_label(label: str) -> str:
    if (
        not isinstance(label, str)
        or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._/-]{0,180}", label)
        or ".." in label
        or label.endswith("/")
    ):
        raise ValueError(f"invalid ClickHouse backup label: {label!r}")
    return label


def _query_id(value: str) -> str:
    if not isinstance(value, str) or not _QUERY_ID.fullmatch(value):
        raise ValueError(f"invalid ClickHouse query_id: {value!r}")
    return value


def partition_key(ts: int) -> int:
    clamped = ts if ts < 4294967295 else 4294967295
    dt = datetime.fromtimestamp(clamped, timezone.utc)
    return dt.year * 100 + dt.month


def calls_ddl(database: str = DATABASE, table: str = CALLS_TABLE) -> str:
    db, tbl = _ident(database), _ident(table)
    return (
        f"CREATE TABLE IF NOT EXISTS {db}.{tbl} ("
        "call_key FixedString(32), computer UInt32, generation UInt64, revision UInt64, "
        "ver UInt64, content_hash FixedString(32), session UInt64, ts UInt64, model UInt32, "
        "kind Nullable(UInt8), usage_kind Nullable(UInt8), "
        "fresh_in Nullable(UInt64), cache_read Nullable(UInt64), cache_write Nullable(UInt64), "
        "out Nullable(UInt64), reasoning Nullable(UInt64), "
        "cache_write_5m Nullable(UInt64), cache_write_1h Nullable(UInt64), "
        "apart UInt8, is_deleted UInt8"
        ") ENGINE = ReplacingMergeTree(ver) "
        "PARTITION BY toYYYYMM(toDateTime(if(ts < 4294967295, ts, 4294967295), 'UTC')) "
        "ORDER BY (session, call_key, computer)"
    )


def encode_call_row(row: CallRow) -> bytes:
    if len(row.call_key) != 32 or len(row.content_hash) != 32:
        raise ValueError("call_key and content_hash must be exact 32-byte digests")
    if row.apart not in (0, 1):
        raise ValueError("apart must be 0 or 1")
    if row.is_deleted not in (0, 1):
        raise ValueError("is_deleted must be 0 or 1")
    parts = [
        _HEAD.pack(
            row.call_key,
            row.computer,
            row.generation,
            row.revision,
            row.ver,
            row.content_hash,
            row.session,
            row.ts,
            row.model,
        )
    ]
    for opt_u8 in (row.kind, row.usage_kind):
        parts.append(b"\x01" if opt_u8 is None else _OPT_U8.pack(0, opt_u8))
    for opt_u64 in (
        row.fresh_in,
        row.cache_read,
        row.cache_write,
        row.out,
        row.reasoning,
        row.cache_write_5m,
        row.cache_write_1h,
    ):
        parts.append(b"\x01" if opt_u64 is None else _OPT_U64.pack(0, opt_u64))
    parts.append(_U8.pack(row.apart))
    parts.append(_U8.pack(row.is_deleted))
    return b"".join(parts)


def encode_calls(rows: Sequence[CallRow]) -> bytes:
    return b"".join(encode_call_row(row) for row in rows)


def _read_opt(raw: memoryview, pos: int, fmt: struct.Struct):
    if pos >= len(raw):
        raise ValueError("truncated RowBinary Nullable flag")
    flag = raw[pos]
    pos += 1
    if flag == 1:
        return None, pos
    if flag != 0 or pos + fmt.size > len(raw):
        raise ValueError("invalid or truncated RowBinary Nullable value")
    return fmt.unpack_from(raw, pos)[0], pos + fmt.size


def decode_calls(raw: bytes) -> List[CallRow]:
    view = memoryview(raw)
    pos, total = 0, len(view)
    rows: List[CallRow] = []
    while pos < total:
        if pos + _HEAD.size > total:
            raise ValueError("truncated RowBinary CallRow header")
        key, computer, generation, revision, ver, chash, session, ts, model = _HEAD.unpack_from(
            view, pos
        )
        pos += _HEAD.size
        kind, pos = _read_opt(view, pos, _U8)
        usage_kind, pos = _read_opt(view, pos, _U8)
        fresh_in, pos = _read_opt(view, pos, _U64)
        cache_read, pos = _read_opt(view, pos, _U64)
        cache_write, pos = _read_opt(view, pos, _U64)
        out, pos = _read_opt(view, pos, _U64)
        reasoning, pos = _read_opt(view, pos, _U64)
        cache_write_5m, pos = _read_opt(view, pos, _U64)
        cache_write_1h, pos = _read_opt(view, pos, _U64)
        if pos >= total:
            raise ValueError("truncated RowBinary apart flag")
        apart = view[pos]
        if apart not in (0, 1):
            raise ValueError("invalid RowBinary apart value")
        pos += 1
        if pos >= total:
            raise ValueError("truncated RowBinary is_deleted flag")
        is_deleted = view[pos]
        if is_deleted not in (0, 1):
            raise ValueError("invalid RowBinary is_deleted value")
        pos += 1
        rows.append(
            CallRow(
                key,
                computer,
                generation,
                revision,
                ver,
                chash,
                session,
                ts,
                model,
                kind,
                usage_kind,
                fresh_in,
                cache_read,
                cache_write,
                out,
                reasoning,
                cache_write_5m,
                cache_write_1h,
                apart,
                is_deleted,
            )
        )
    return rows


def _parse_loopback_url(url: str):
    parsed = urllib.parse.urlsplit(url)
    if (
        parsed.scheme != "http"
        or not parsed.hostname
        or parsed.username
        or parsed.password
        or parsed.path not in ("", "/")
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError("ClickHouse URL must be plain loopback http://<ip>:<port>")
    if not ipaddress.ip_address(parsed.hostname).is_loopback:
        raise ValueError("ClickHouse client requires a numeric loopback address")
    return parsed.hostname, parsed.port or DEFAULT_PORT


class ClickHouseClient:
    """Thread-safe stdlib HTTP client for a loopback ClickHouse server."""

    def __init__(
        self,
        url: str = f"http://127.0.0.1:{DEFAULT_PORT}",
        *,
        database: str = DATABASE,
        table: str = CALLS_TABLE,
        timeout: float = 15.0,
    ):
        self.host, self.port = _parse_loopback_url(url)
        self.database = _ident(database)
        self.table = _ident(table)
        self.timeout = timeout
        self._local = threading.local()
        self._lock = threading.Lock()
        self._conns: List[http.client.HTTPConnection] = []

    def _conn(self, timeout: float) -> http.client.HTTPConnection:
        conn = getattr(self._local, "conn", None)
        if conn is None or conn.timeout != timeout:
            if conn is not None:
                self._drop_conn(conn)
            conn = http.client.HTTPConnection(self.host, self.port, timeout=timeout)
            self._local.conn = conn
            with self._lock:
                self._conns.append(conn)
        return conn

    def _drop_conn(self, conn: http.client.HTTPConnection) -> None:
        if getattr(self._local, "conn", None) is conn:
            self._local.conn = None
        with self._lock:
            if conn in self._conns:
                self._conns.remove(conn)
        try:
            conn.close()
        except OSError:
            pass

    def request(
        self,
        query: Optional[str] = None,
        *,
        body: bytes = b"",
        params: Optional[Mapping[str, str]] = None,
        timeout: Optional[float] = None,
    ) -> bytes:
        qs: Dict[str, str] = {}
        if query is not None:
            qs["query"] = query
        if params:
            qs.update(params)
        path = "/?" + urllib.parse.urlencode(qs) if qs else "/"
        wait = self.timeout if timeout is None else timeout
        for attempt in range(2):
            conn = self._conn(wait)
            try:
                conn.request("POST", path, body=body, headers={"Connection": "keep-alive"})
                resp = conn.getresponse()
                data = resp.read()
                if resp.status != 200:
                    raise HubError(503, "unavailable")
                return data
            except (http.client.RemoteDisconnected, BrokenPipeError):
                self._drop_conn(conn)
                if attempt == 0:
                    continue
                raise HubError(503, "unavailable") from None
            except (http.client.HTTPException, OSError, TimeoutError):
                self._drop_conn(conn)
                raise HubError(503, "unavailable") from None
        raise HubError(503, "unavailable")

    def ping(self) -> bool:
        try:
            return self.request("SELECT 1", timeout=min(self.timeout, 5.0)).strip() == b"1"
        except HubError:
            return False

    def ensure_schema(self) -> None:
        self.request(f"CREATE DATABASE IF NOT EXISTS {self.database}")
        self.request(calls_ddl(self.database, self.table))

    def insert_calls(
        self,
        rows: Sequence[CallRow],
        *,
        async_insert: bool = True,
        query_id: Optional[str] = None,
    ) -> int:
        if not rows:
            return 0
        cols = ",".join(CALLS_COLUMNS)
        sql = f"INSERT INTO {self.database}.{self.table} ({cols}) FORMAT RowBinary"
        params: Dict[str, str] = dict(ASYNC_INSERT_PARAMS) if async_insert else {}
        if query_id is not None:
            params["query_id"] = _query_id(query_id)
        self.request(sql, body=encode_calls(rows), params=params or None)
        return len(rows)

    def settle_queries(self, query_ids: Sequence[str]) -> List[str]:
        """Synchronously kill/flush any in-flight queries and return IDs still active."""
        unique = list(dict.fromkeys(_query_id(qid) for qid in query_ids))
        if not unique:
            return []
        wanted = set(unique)
        in_list = ",".join(f"'{qid}'" for qid in unique)
        self.request(body=f"KILL QUERY WHERE query_id IN ({in_list}) SYNC".encode("utf-8"))
        self.request(
            body=f"SYSTEM FLUSH ASYNC INSERT QUEUE {self.database}.{self.table}".encode("utf-8")
        )
        still_running = {
            cols[0]
            for cols in self.query_tsv(
                f"SELECT query_id FROM system.processes WHERE query_id IN ({in_list})"
            )
            if cols
        }
        still_queued = {
            cols[0]
            for cols in self.query_tsv(
                "SELECT arrayJoin(query_ids) FROM system.asynchronous_inserts "
                f"WHERE database = '{self.database}' AND table = '{self.table}'"
            )
            if cols and cols[0] in wanted
        }
        return sorted(still_running | still_queued)

    def query_tsv(self, sql: str, *, params: Optional[Mapping[str, str]] = None) -> List[List[str]]:
        merged = dict(params or {})
        if re.search(r"\bFINAL\b", sql, re.IGNORECASE):
            merged.update(FINAL_READ_PARAMS)
        body = (sql.rstrip() + " FORMAT TabSeparated").encode("utf-8")
        raw = self.request(body=body, params=merged or None).decode("utf-8")
        return [line.split("\t") for line in raw.splitlines() if line]

    def command(self, sql: str) -> None:
        """Run one statement that returns no rows, such as a synchronous DELETE."""
        self.request(body=sql.encode("utf-8"))

    def backup_table(self, label: str) -> None:
        """Online BACKUP of the calls table onto the server's backups disk."""
        self.command(
            f"BACKUP TABLE {self.database}.{self.table} TO Disk('backups', '{_backup_label(label)}')"
        )

    def restore_table_as(self, label: str, stage: str) -> None:
        """Restore calls into a new table, leaving the live table in place."""
        self.command(
            f"RESTORE TABLE {self.database}.{self.table} AS {self.database}.{_ident(stage)} "
            f"FROM Disk('backups', '{_backup_label(label)}')"
        )

    def exchange_tables(self, left: str, right: str) -> None:
        """Atomically swap two table names in this database."""
        self.command(
            f"EXCHANGE TABLES {self.database}.{_ident(left)} AND {self.database}.{_ident(right)}"
        )

    def rename_table(self, old: str, new: str) -> None:
        self.command(f"RENAME TABLE {self.database}.{_ident(old)} TO {self.database}.{_ident(new)}")

    def drop_table(self, name: str) -> None:
        self.command(f"DROP TABLE IF EXISTS {self.database}.{_ident(name)}")

    def table_exists(self, name: str) -> bool:
        rows = self.query_tsv(
            "SELECT count() FROM system.tables "
            f"WHERE database = '{self.database}' AND name = '{_ident(name)}'"
        )
        return bool(rows) and rows[0][0] not in ("", "0", "\\N")

    def parts_bytes(self) -> int:
        """Bytes in active calls parts, used as the backup size estimate."""
        rows = self.query_tsv(
            "SELECT sum(bytes_on_disk) FROM system.parts "
            f"WHERE database = '{self.database}' AND table = '{self.table}' AND active"
        )
        if not rows or rows[0][0] in ("", "\\N"):
            return 0
        return int(rows[0][0])

    def calls_progress(self) -> tuple:
        """Live call count and newest timestamp. Empty is (0, 0)."""
        rows = self.query_tsv(
            f"SELECT count(), max(ts) FROM {self.database}.{self.table} FINAL WHERE is_deleted = 0"
        )
        if not rows:
            return 0, 0
        count = int(rows[0][0] or 0)
        newest = 0 if len(rows[0]) < 2 or rows[0][1] in ("", "\\N") else int(rows[0][1])
        return count, newest

    def calls_are_newer(self, stage: str, closed_keys: Sequence[bytes]) -> bool:
        """True when a live call is ahead of the restored stage table.

        A live key missing from the stage is not newer when that key is already
        in the backup's closed_calls, matching the SQLite hub comparison.
        """
        stage_name = _ident(stage)
        live = f"{self.database}.{self.table}"
        staged = f"{self.database}.{stage_name}"
        changed = (
            f"SELECT 1 FROM {live} AS l FINAL INNER JOIN {staged} AS b FINAL "
            "ON b.call_key = l.call_key AND b.computer = l.computer "
            "WHERE l.is_deleted = 0 AND b.is_deleted = 0 AND ("
            "l.generation > b.generation OR "
            "(l.generation = b.generation AND l.revision > b.revision) OR "
            "(l.generation = b.generation AND l.revision = b.revision "
            "AND l.content_hash != b.content_hash)) LIMIT 1"
        )
        if self.query_tsv(changed):
            return True
        missing = (
            f"SELECT lower(hex(l.call_key)) FROM {live} AS l FINAL "
            f"WHERE l.is_deleted = 0 AND (l.call_key, l.computer) NOT IN ("
            f"SELECT call_key, computer FROM {staged} FINAL WHERE is_deleted = 0)"
        )
        closed = {key.hex() for key in closed_keys}
        for row in self.query_tsv(missing):
            if row and row[0].lower() not in closed:
                return True
        return False

    def query_calls(self, where_sql: str, *, include_deleted: bool = False) -> List[CallRow]:
        cols = ",".join(CALLS_COLUMNS)
        predicate = where_sql if include_deleted else f"({where_sql}) AND is_deleted = 0"
        sql = f"SELECT {cols} FROM {self.database}.{self.table} FINAL WHERE {predicate} FORMAT RowBinary"
        return decode_calls(self.request(body=sql.encode("utf-8"), params=FINAL_READ_PARAMS))

    def close(self) -> None:
        with self._lock:
            conns = list(self._conns)
            self._conns.clear()
        self._local.conn = None
        for conn in conns:
            try:
                conn.close()
            except OSError:
                pass
