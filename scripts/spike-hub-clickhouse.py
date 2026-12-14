#!/usr/bin/env python3
"""Run the 10-minute ClickHouse hybrid storage spike from docs/adr-004-revisit.md."""

from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import math
import os
import shutil
import sqlite3
import subprocess
import threading
import time
import urllib.parse
import uuid
from contextlib import closing
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

IMAGE = "clickhouse/clickhouse-server:24.8"
HOST = "127.0.0.1"
PORT = 18123
PROBE_PORT = 18124
DAY = 86400
START = 1796083200
END = START + 30 * DAY
SEED_CALLS = 9_000_000
OLD_CALLS = 40_000
OLD_SESSIONS = 40
OLD_SESSION_BASE = 500_000_000
JOB_COUNT = 20_000
SELECTED_JOBS = 5_000
CALLS_PER_JOB = 50
LOOSE_SESSIONS = 17_000
LOOSE_SESSION_BASE = 100_000
MODELS = ("gpt-5.5", "claude-opus-4-5", "claude-sonnet-4-5", "other")
TOKENS = (12, 3, 0, 5)  # fresh_in, cache_read, cache_write, out

NO_LOGS_XML = """<clickhouse>
  <listen_host>0.0.0.0</listen_host>
  <logger>
    <level>warning</level>
    <console>1</console>
  </logger>
  <mark_cache_size>67108864</mark_cache_size>
  <uncompressed_cache_size>0</uncompressed_cache_size>
  <query_log remove="1"/>
  <query_thread_log remove="1"/>
  <query_views_log remove="1"/>
  <part_log remove="1"/>
  <metric_log remove="1"/>
  <asynchronous_metric_log remove="1"/>
  <trace_log remove="1"/>
  <text_log remove="1"/>
  <session_log remove="1"/>
  <processors_profile_log remove="1"/>
  <opentelemetry_span_log remove="1"/>
  <error_log remove="1"/>
  <crash_log remove="1"/>
</clickhouse>
"""

BACKUPS_XML = """<clickhouse>
  <storage_configuration>
    <disks>
      <backups>
        <type>local</type>
        <path>/backups/</path>
      </backups>
    </disks>
  </storage_configuration>
  <backups>
    <allowed_disk>backups</allowed_disk>
  </backups>
</clickhouse>
"""

USERS_XML = """<clickhouse>
  <users>
    <default>
      <networks>
        <ip>::/0</ip>
      </networks>
      <access_management>1</access_management>
    </default>
  </users>
</clickhouse>
"""

META_SCHEMA = """
CREATE TABLE computers(
  machine TEXT PRIMARY KEY,
  generation INTEGER NOT NULL,
  delivered_through INTEGER NOT NULL
);
CREATE TABLE receipts(
  machine TEXT NOT NULL,
  generation INTEGER NOT NULL,
  batch_id TEXT NOT NULL,
  digest TEXT NOT NULL,
  first_seq INTEGER NOT NULL,
  last_seq INTEGER NOT NULL,
  PRIMARY KEY(machine, generation, batch_id)
) WITHOUT ROWID;
CREATE TABLE hub_jobs(
  job_id TEXT PRIMARY KEY,
  revision INTEGER NOT NULL,
  agent TEXT NOT NULL,
  model TEXT NOT NULL,
  started_at INTEGER NOT NULL,
  finished_at INTEGER,
  outcome TEXT NOT NULL,
  session_id INTEGER NOT NULL
);
CREATE INDEX hub_jobs_started ON hub_jobs(started_at);
CREATE INDEX hub_jobs_open ON hub_jobs(outcome, started_at) WHERE outcome='open';
CREATE TABLE hub_reviews(
  job_id TEXT NOT NULL,
  round INTEGER NOT NULL,
  revision INTEGER NOT NULL,
  verdict TEXT NOT NULL,
  reviewed_at INTEGER NOT NULL,
  PRIMARY KEY(job_id, round)
);
CREATE TABLE closed_jobs(
  job_id TEXT PRIMARY KEY,
  calls INTEGER NOT NULL,
  fresh_in INTEGER NOT NULL,
  cache_read INTEGER NOT NULL,
  cache_write INTEGER NOT NULL,
  out INTEGER NOT NULL
);
CREATE TABLE closed_calls(
  call_key TEXT PRIMARY KEY
) WITHOUT ROWID;
"""

CH_DDL = """
CREATE TABLE hub_spike.calls (
  call_key FixedString(64),
  computer UInt16,
  generation UInt32,
  revision UInt64,
  ver UInt64,
  content_hash FixedString(64),
  session UInt32,
  ts UInt32,
  model LowCardinality(String),
  kind UInt8,
  usage_kind UInt8,
  fresh_in UInt64,
  cache_read UInt64,
  cache_write UInt64,
  out UInt64,
  reasoning UInt64,
  cache_write_5m UInt64,
  cache_write_1h UInt64,
  apart UInt8
) ENGINE = ReplacingMergeTree(ver)
PARTITION BY toYYYYMM(toDateTime(ts))
ORDER BY (session, call_key, computer)
"""


def percentile(values: list[float], pct: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, math.ceil(pct / 100.0 * len(ordered)) - 1))
    return ordered[idx]


def summarize(values: list[float]) -> dict[str, Any]:
    return {
        "count": len(values),
        "p50": round(percentile(values, 50) or 0.0, 4) if values else None,
        "p95": round(percentile(values, 95) or 0.0, 4) if values else None,
        "p99": round(percentile(values, 99) or 0.0, 4) if values else None,
        "max": round(max(values), 4) if values else None,
    }


def ch_request(
    port: int,
    query: str | None = None,
    body: bytes = b"",
    params: dict[str, str] | None = None,
    timeout: float = 120.0,
) -> bytes:
    qs: dict[str, str] = {}
    if query is not None:
        qs["query"] = query
    if params:
        qs.update(params)
    path = "/?" + urllib.parse.urlencode(qs) if qs else "/"
    conn = http.client.HTTPConnection(HOST, port, timeout=timeout)
    try:
        conn.request("POST", path, body=body)
        resp = conn.getresponse()
        data = resp.read()
        if resp.status != 200:
            raise RuntimeError(f"ClickHouse HTTP {resp.status}: {data.decode('utf-8', 'replace')}")
        return data
    finally:
        conn.close()


def wait_clickhouse(port: int, timeout: float = 30.0) -> tuple[bool, float, str]:
    start = time.monotonic()
    last_err = ""
    while time.monotonic() - start < timeout:
        try:
            out = ch_request(port, "SELECT 1", timeout=2.0).strip()
            if out == b"1":
                return True, time.monotonic() - start, ""
        except Exception as exc:  # noqa: BLE001
            last_err = str(exc)
        time.sleep(0.25)
    return False, time.monotonic() - start, last_err


def run_cmd(cmd: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, text=True, capture_output=True, check=check)


def remove_container(name: str) -> None:
    run_cmd(["docker", "rm", "-f", name], check=False)


def prepare_dirs(base: Path) -> dict[str, Path]:
    dirs = {
        "data": base / "ch-data",
        "logs": base / "ch-logs",
        "backups": base / "ch-backups",
        "config": base / "ch-config.d",
        "users": base / "ch-users.d",
    }
    for path in dirs.values():
        path.mkdir(parents=True, exist_ok=True)
    (dirs["config"] / "no-logs.xml").write_text(NO_LOGS_XML)
    (dirs["config"] / "backups.xml").write_text(BACKUPS_XML)
    (dirs["users"] / "loopback.xml").write_text(USERS_XML)
    return dirs


def start_container(name: str, port: int, mem: str, cpus: str, dirs: dict[str, Path]) -> None:
    remove_container(name)
    uid_gid = f"{os.getuid()}:{os.getgid()}"
    cmd = [
        "docker",
        "run",
        "-d",
        "--name",
        name,
        "--user",
        uid_gid,
        "--cpus",
        cpus,
        "--memory",
        mem,
        "--memory-swap",
        mem,
        "--ulimit",
        "nofile=65536:65536",
        "-p",
        f"{HOST}:{port}:8123",
        "-e",
        "CLICKHOUSE_SKIP_USER_SETUP=1",
        "-v",
        f"{dirs['data']}:/var/lib/clickhouse",
        "-v",
        f"{dirs['logs']}:/var/log/clickhouse-server",
        "-v",
        f"{dirs['backups']}:/backups",
        "-v",
        f"{dirs['config']}:/etc/clickhouse-server/config.d:ro",
        "-v",
        f"{dirs['users']}:/etc/clickhouse-server/users.d:ro",
        IMAGE,
    ]
    run_cmd(cmd)


def container_cgroup(name: str) -> tuple[int | None, Path | None]:
    res = run_cmd(["docker", "inspect", "--format", "{{.State.Pid}}", name], check=False)
    if res.returncode != 0:
        return None, None
    try:
        pid = int(res.stdout.strip())
    except ValueError:
        return None, None
    if pid <= 0:
        return None, None
    try:
        line = Path(f"/proc/{pid}/cgroup").read_text().strip().splitlines()[0]
        rel = line.split("::")[1].lstrip("/")
        cg = Path("/sys/fs/cgroup") / rel
        return pid, cg if cg.exists() else None
    except OSError:
        return pid, None


def read_container_stats(name: str, port: int) -> dict[str, Any]:
    pid, cg = container_cgroup(name)
    stats: dict[str, Any] = {"at": time.monotonic(), "pid": pid}
    if pid:
        try:
            for line in Path(f"/proc/{pid}/status").read_text().splitlines():
                if line.startswith("VmRSS:"):
                    stats["proc_rss"] = int(line.split()[1]) * 1024
                elif line.startswith("VmHWM:"):
                    stats["proc_hwm"] = int(line.split()[1]) * 1024
        except OSError:
            pass
    if cg:
        for fname, key in (("memory.current", "cgroup_mem"), ("memory.peak", "cgroup_peak")):
            try:
                stats[key] = int((cg / fname).read_text().strip())
            except OSError:
                pass
        try:
            for line in (cg / "memory.stat").read_text().splitlines():
                if line.startswith("anon "):
                    stats["cgroup_anon"] = int(line.split()[1])
        except OSError:
            pass
        try:
            wbytes = 0
            for line in (cg / "io.stat").read_text().splitlines():
                for token in line.split():
                    if token.startswith("wbytes="):
                        wbytes += int(token.split("=", 1)[1])
            stats["io_wbytes"] = wbytes
        except OSError:
            pass
        try:
            for line in (cg / "cpu.stat").read_text().splitlines():
                if line.startswith("usage_usec "):
                    stats["cpu_usec"] = int(line.split()[1])
        except OSError:
            pass
    try:
        raw = ch_request(
            port,
            "SELECT (SELECT count() FROM system.parts WHERE active AND database='hub_spike'), "
            "(SELECT value FROM system.asynchronous_metrics WHERE metric='MemoryResident') "
            "FORMAT TabSeparated",
            timeout=5.0,
        ).decode()
        parts_s, res_s = raw.strip().split("\t")
        stats["active_parts"] = int(parts_s)
        stats["ch_resident"] = int(float(res_s))
    except Exception:  # noqa: BLE001
        pass
    try:
        for line in Path("/proc/self/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                stats["harness_rss"] = int(line.split()[1]) * 1024
    except OSError:
        pass
    return stats


def probe_512m_boot(scratch: Path) -> dict[str, Any]:
    probe_dir = scratch / "probe-512m"
    dirs = prepare_dirs(probe_dir)
    name = "erg-hub-ch-probe-512m"
    try:
        start_container(name, PROBE_PORT, "512m", "0.5", dirs)
        ok, elapsed, err = wait_clickhouse(PROBE_PORT, timeout=20.0)
        st = read_container_stats(name, PROBE_PORT) if ok else {}
        return {
            "boot_ok": ok,
            "boot_seconds": round(elapsed, 2),
            "rss_bytes": st.get("ch_resident") or st.get("proc_rss") or st.get("cgroup_mem"),
            "error": err if not ok else "",
        }
    finally:
        remove_container(name)
        shutil.rmtree(probe_dir, ignore_errors=True)


def seed_clickhouse(port: int) -> dict[str, Any]:
    t0 = time.monotonic()
    ch_request(port, "CREATE DATABASE IF NOT EXISTS hub_spike")
    ch_request(port, "DROP TABLE IF EXISTS hub_spike.calls")
    ch_request(port, CH_DDL)
    chunk_size = 3_000_000
    for offset in range(0, SEED_CALLS, chunk_size):
        count = min(chunk_size, SEED_CALLS - offset)
        sql = f"""
        INSERT INTO hub_spike.calls
        SELECT
          lower(hex(SHA256(concat('c:', toString(n))))) AS call_key,
          toUInt16(1) AS computer,
          toUInt32(1) AS generation,
          toUInt64(n + 1) AS revision,
          bitShiftLeft(toUInt64(1), 40) + toUInt64(n + 1) AS ver,
          lower(hex(SHA256(concat('h:', toString(n))))) AS content_hash,
          toUInt32(
            multiIf(
              n < {OLD_CALLS}, toInt64({OLD_SESSION_BASE}) + toInt64(n % {OLD_SESSIONS}),
              n < {OLD_CALLS + JOB_COUNT * CALLS_PER_JOB},
                toInt64(1) + toInt64((n - {OLD_CALLS}) % {JOB_COUNT}),
              toInt64({LOOSE_SESSION_BASE}) + toInt64((n - {OLD_CALLS + JOB_COUNT * CALLS_PER_JOB}) % {LOOSE_SESSIONS})
            )
          ) AS session,
          toUInt32(
            if(
              n < {OLD_CALLS},
              toInt64({START - 100 * DAY}) + toInt64(n % {DAY}),
              toInt64({START}) + toInt64(n % {30 * DAY})
            )
          ) AS ts,
          arrayElement(['gpt-5.5','claude-opus-4-5','claude-sonnet-4-5','other'], (n % 4) + 1) AS model,
          toUInt8(0) AS kind,
          toUInt8(0) AS usage_kind,
          toUInt64({TOKENS[0]}) AS fresh_in,
          toUInt64({TOKENS[1]}) AS cache_read,
          toUInt64({TOKENS[2]}) AS cache_write,
          toUInt64({TOKENS[3]}) AS out,
          toUInt64(0) AS reasoning,
          toUInt64(0) AS cache_write_5m,
          toUInt64(0) AS cache_write_1h,
          toUInt8(0) AS apart
        FROM (SELECT number + {offset} AS n FROM numbers({count}))
        """
        ch_request(port, body=sql.encode(), timeout=180.0)
    elapsed = time.monotonic() - t0
    meta = ch_request(
        port,
        "SELECT count(), sum(bytes_on_disk) FROM system.parts "
        "WHERE active AND database='hub_spike' AND table='calls' FORMAT TabSeparated",
    ).decode()
    parts_s, bytes_s = meta.strip().split("\t")
    rows_s = ch_request(port, "SELECT count() FROM hub_spike.calls FORMAT TabSeparated").decode()
    return {
        "seed_seconds": round(elapsed, 2),
        "seed_rows": int(rows_s.strip()),
        "seed_parts": int(parts_s),
        "seed_bytes_on_disk": int(bytes_s),
    }


def seed_meta_sqlite(path: Path) -> None:
    if path.exists():
        path.unlink()
    with closing(sqlite3.connect(str(path), timeout=30.0)) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=NORMAL")
        db.executescript(META_SCHEMA)
        jobs = []
        reviews = []
        for idx in range(JOB_COUNT):
            jid = str(uuid.UUID(int=idx + 1))
            started = START + (idx % 20) * DAY if idx < SELECTED_JOBS else END + DAY + idx
            outcome = "open" if idx % 200 == 0 else "finished"
            finished = None if outcome == "open" else started + 600
            jobs.append(
                (
                    jid,
                    1,
                    "claude" if idx % 2 == 0 else "codex",
                    MODELS[idx % 4],
                    started,
                    finished,
                    outcome,
                    idx + 1,
                )
            )
            reviews.append((jid, 1, 1, "pass" if idx % 5 else "changes", started + 700))
        db.executemany("INSERT INTO hub_jobs VALUES(?,?,?,?,?,?,?,?)", jobs)
        db.executemany("INSERT INTO hub_reviews VALUES(?,?,?,?,?)", reviews)
        db.commit()


@dataclass
class RunState:
    meta_lock: threading.Lock = field(default_factory=threading.Lock)
    expected_lock: threading.Lock = field(default_factory=threading.Lock)
    expected_selected_calls: int = SELECTED_JOBS * CALLS_PER_JOB
    expected_selected_tokens: list[int] = field(
        default_factory=lambda: [SELECTED_JOBS * CALLS_PER_JOB * t for t in TOKENS]
    )
    batch_latencies: list[float] = field(default_factory=list)
    batch_failures: int = 0
    offered_calls: int = 0
    accepted_calls: int = 0
    accepted_batches: int = 0
    scorecard_latencies: list[float] = field(default_factory=list)
    scorecard_failures: int = 0
    work_write_latencies: list[float] = field(default_factory=list)
    work_read_latencies: list[float] = field(default_factory=list)
    work_failures: int = 0


def build_batch_tsv(sender_id: int, first_seq: int, size: int) -> tuple[bytes, int, list[int]]:
    lines = []
    sel_calls = 0
    sel_tokens = [0, 0, 0, 0]
    computer = sender_id + 2
    ver_base = 1 << 40
    for offset in range(size):
        seq = first_seq + offset
        call_num = SEED_CALLS + 1 + sender_id * 1_000_000 + seq
        key = hashlib.sha256(f"live:{call_num}".encode()).hexdigest()
        chash = hashlib.sha256(f"h:{call_num}".encode()).hexdigest()
        if seq % 4 == 0:
            session = 1 + (call_num % SELECTED_JOBS)
            sel_calls += 1
            for i, val in enumerate(TOKENS):
                sel_tokens[i] += val
        else:
            session = LOOSE_SESSION_BASE + (call_num % LOOSE_SESSIONS)
        ts = START + (call_num % (30 * DAY))
        model = MODELS[call_num % 4]
        lines.append(
            f"{key}\t{computer}\t1\t{seq}\t{ver_base + seq}\t{chash}\t{session}\t{ts}\t"
            f"{model}\t0\t0\t{TOKENS[0]}\t{TOKENS[1]}\t{TOKENS[2]}\t{TOKENS[3]}\t0\t0\t0\t0\n"
        )
    return "".join(lines).encode(), sel_calls, sel_tokens


def sender_worker(
    sender_id: int,
    batch_size: int,
    interval: float,
    initial_delay: float,
    port: int,
    meta_db: sqlite3.Connection,
    state: RunState,
    deadline: float,
    stop: threading.Event,
) -> None:
    machine = f"sender-{sender_id:02d}"
    seq = 1
    due = time.monotonic() + initial_delay
    insert_params = {
        "query": "INSERT INTO hub_spike.calls FORMAT TabSeparated",
        "async_insert": "1",
        "wait_for_async_insert": "1",
        "async_insert_busy_timeout_ms": "200",
        "async_insert_max_data_size": "10485760",
    }
    while not stop.is_set() and time.monotonic() < deadline:
        wait_s = due - time.monotonic()
        if wait_s > 0 and stop.wait(min(wait_s, max(0.0, deadline - time.monotonic()))):
            break
        if time.monotonic() >= deadline:
            break
        due += interval
        payload, sel_calls, sel_tokens = build_batch_tsv(sender_id, seq, batch_size)
        digest = hashlib.sha256(payload).hexdigest()
        batch_id = str(uuid.uuid4())
        with state.expected_lock:
            state.offered_calls += batch_size
        t0 = time.monotonic()
        try:
            ch_request(port, params=insert_params, body=payload, timeout=15.0)
            with state.meta_lock:
                meta_db.execute("BEGIN IMMEDIATE")
                meta_db.execute(
                    "INSERT INTO computers(machine,generation,delivered_through) VALUES(?,1,?) "
                    "ON CONFLICT(machine) DO UPDATE SET delivered_through=excluded.delivered_through",
                    (machine, seq + batch_size - 1),
                )
                meta_db.execute(
                    "INSERT INTO receipts VALUES(?,1,?,?,?,?)",
                    (machine, batch_id, digest, seq, seq + batch_size - 1),
                )
                meta_db.commit()
            elapsed = time.monotonic() - t0
            with state.expected_lock:
                state.batch_latencies.append(elapsed)
                state.accepted_calls += batch_size
                state.accepted_batches += 1
                state.expected_selected_calls += sel_calls
                for i in range(4):
                    state.expected_selected_tokens[i] += sel_tokens[i]
            seq += batch_size
        except Exception:  # noqa: BLE001
            with state.expected_lock:
                state.batch_failures += 1


def run_scorecard_once(port: int, meta_path: Path) -> tuple[int, list[int]]:
    with closing(sqlite3.connect(f"file:{meta_path}?mode=ro", uri=True, timeout=30.0)) as db:
        db.execute("BEGIN")
        jobs = db.execute(
            "SELECT job_id, agent, model, outcome, started_at, finished_at, session_id "
            "FROM hub_jobs WHERE started_at >= ? AND started_at < ?",
            (START, END),
        ).fetchall()
        _reviews = db.execute(
            "SELECT job_id, round, verdict FROM hub_reviews "
            "WHERE job_id IN (SELECT job_id FROM hub_jobs WHERE started_at >= ? AND started_at < ?)",
            (START, END),
        ).fetchall()
        _closed = db.execute("SELECT job_id, calls FROM closed_jobs").fetchall()
        db.rollback()
    sessions = sorted({row[6] for row in jobs})
    in_list = ",".join(str(s) for s in sessions)
    sql = (
        "SELECT session, model, count(), sum(fresh_in), sum(cache_read), "
        "sum(cache_write), sum(out) "
        f"FROM hub_spike.calls FINAL WHERE session IN ({in_list}) "
        "GROUP BY session, model FORMAT TabSeparated"
    )
    raw = ch_request(port, body=sql.encode(), timeout=30.0).decode()
    total_calls = 0
    totals = [0, 0, 0, 0]
    for line in raw.splitlines():
        if not line:
            continue
        cols = line.split("\t")
        total_calls += int(cols[2])
        for i in range(4):
            totals[i] += int(cols[3 + i])
    return total_calls, totals


def scorecard_worker(
    port: int, meta_path: Path, state: RunState, deadline: float, stop: threading.Event
) -> None:
    due = time.monotonic() + 5.0
    while not stop.is_set() and time.monotonic() < deadline:
        wait_s = due - time.monotonic()
        if wait_s > 0 and stop.wait(min(wait_s, max(0.0, deadline - time.monotonic()))):
            break
        if time.monotonic() >= deadline:
            break
        due += 10.0
        t0 = time.monotonic()
        try:
            run_scorecard_once(port, meta_path)
            elapsed = time.monotonic() - t0
            with state.expected_lock:
                state.scorecard_latencies.append(elapsed)
        except Exception:  # noqa: BLE001
            with state.expected_lock:
                state.scorecard_failures += 1


def work_worker(
    meta_db: sqlite3.Connection,
    meta_path: Path,
    state: RunState,
    deadline: float,
    stop: threading.Event,
) -> None:
    idx = 0
    next_write = time.monotonic() + 3.0
    next_read = time.monotonic() + 1.0
    with closing(sqlite3.connect(f"file:{meta_path}?mode=ro", uri=True, timeout=30.0)) as rdb:
        while not stop.is_set() and time.monotonic() < deadline:
            now = time.monotonic()
            if now >= next_write:
                next_write += 6.0  # 10 job+review pairs/min
                idx += 1
                jid = str(uuid.UUID(int=JOB_COUNT + idx + 1))
                t0 = time.monotonic()
                try:
                    with state.meta_lock:
                        meta_db.execute("BEGIN IMMEDIATE")
                        meta_db.execute(
                            "INSERT INTO hub_jobs VALUES(?,1,'claude','gpt-5.5',?,?,?,?)",
                            (
                                jid,
                                END + 2 * DAY + idx,
                                END + 2 * DAY + idx + 300,
                                "finished",
                                LOOSE_SESSION_BASE + idx,
                            ),
                        )
                        meta_db.execute(
                            "INSERT INTO hub_reviews VALUES(?,1,1,'pass',?)",
                            (jid, END + 2 * DAY + idx + 400),
                        )
                        meta_db.commit()
                    elapsed = time.monotonic() - t0
                    with state.expected_lock:
                        state.work_write_latencies.append(elapsed)
                except Exception:  # noqa: BLE001
                    with state.expected_lock:
                        state.work_failures += 1
            if now >= next_read:
                next_read += 2.0
                target_jid = str(uuid.UUID(int=1 + (idx * 37) % JOB_COUNT))
                t0 = time.monotonic()
                try:
                    rdb.execute("SELECT * FROM hub_jobs WHERE job_id=?", (target_jid,)).fetchone()
                    rdb.execute(
                        "SELECT * FROM hub_reviews WHERE job_id=?", (target_jid,)
                    ).fetchall()
                    rdb.execute(
                        "SELECT job_id FROM hub_jobs WHERE outcome='open' ORDER BY started_at LIMIT 20"
                    ).fetchall()
                    elapsed = time.monotonic() - t0
                    with state.expected_lock:
                        state.work_read_latencies.append(elapsed)
                except Exception:  # noqa: BLE001
                    with state.expected_lock:
                        state.work_failures += 1
            stop.wait(0.2)


def run_closing_delete(port: int, meta_db: sqlite3.Connection, state: RunState) -> dict[str, Any]:
    t0 = time.monotonic()
    s_lo, s_hi = OLD_SESSION_BASE, OLD_SESSION_BASE + OLD_SESSIONS - 1
    before = int(
        ch_request(
            port,
            f"SELECT count() FROM hub_spike.calls FINAL WHERE session BETWEEN {s_lo} AND {s_hi} "
            "FORMAT TabSeparated",
        )
        .decode()
        .strip()
    )
    keys_raw = ch_request(
        port,
        f"SELECT DISTINCT call_key FROM hub_spike.calls WHERE session BETWEEN {s_lo} AND {s_hi} "
        "FORMAT TabSeparated",
        timeout=60.0,
    ).decode()
    keys = [(line,) for line in keys_raw.splitlines() if line]
    with state.meta_lock:
        meta_db.execute("BEGIN IMMEDIATE")
        meta_db.executemany("INSERT OR IGNORE INTO closed_calls(call_key) VALUES(?)", keys)
        meta_db.commit()
    ch_request(
        port,
        f"DELETE FROM hub_spike.calls WHERE session BETWEEN {s_lo} AND {s_hi} "
        "SETTINGS mutations_sync = 1",
        timeout=120.0,
    )
    after = int(
        ch_request(
            port,
            f"SELECT count() FROM hub_spike.calls FINAL WHERE session BETWEEN {s_lo} AND {s_hi} "
            "FORMAT TabSeparated",
        )
        .decode()
        .strip()
    )
    return {
        "elapsed_seconds": round(time.monotonic() - t0, 3),
        "before_rows": before,
        "after_rows": after,
        "tombstones_saved": len(keys),
    }


def run_online_backup(port: int, meta_path: Path, backup_dir: Path) -> dict[str, Any]:
    t0 = time.monotonic()
    ch_request(
        port,
        "BACKUP TABLE hub_spike.calls TO Disk('backups', 'calls_backup')",
        timeout=180.0,
    )
    t_ch = time.monotonic() - t0
    dst_meta = backup_dir / "meta.db.bak"
    with closing(sqlite3.connect(f"file:{meta_path}?mode=ro", uri=True, timeout=30.0)) as src:
        with closing(sqlite3.connect(str(dst_meta), timeout=30.0)) as dst:
            src.backup(dst)
    total = time.monotonic() - t0
    b_bytes = sum(p.stat().st_size for p in backup_dir.rglob("*") if p.is_file())
    return {
        "ch_backup_seconds": round(t_ch, 3),
        "total_backup_seconds": round(total, 3),
        "backup_bytes": b_bytes,
    }


def run_recovery_check(port: int, meta_db: sqlite3.Connection, meta_path: Path) -> dict[str, Any]:
    before_calls, before_tokens = run_scorecard_once(port, meta_path)
    payload, sel_calls, sel_tokens = build_batch_tsv(99, 1, 500)
    params = {
        "query": "INSERT INTO hub_spike.calls FORMAT TabSeparated",
        "async_insert": "1",
        "wait_for_async_insert": "1",
    }
    # Simulate crash after ClickHouse insert before SQLite receipt commit.
    ch_request(port, params=params, body=payload, timeout=15.0)
    # Replay exact same 500-call batch and commit receipt.
    ch_request(port, params=params, body=payload, timeout=15.0)
    digest = hashlib.sha256(payload).hexdigest()
    meta_db.execute("BEGIN IMMEDIATE")
    meta_db.execute(
        "INSERT INTO receipts VALUES('sender-99',1,?,?,1,500)", (str(uuid.uuid4()), digest)
    )
    meta_db.commit()
    after_calls, after_tokens = run_scorecard_once(port, meta_path)
    exact = (after_calls == before_calls + sel_calls) and all(
        after_tokens[i] == before_tokens[i] + sel_tokens[i] for i in range(4)
    )
    return {
        "exact_after_replay": exact,
        "added_selected_calls": after_calls - before_calls,
        "expected_added_calls": sel_calls,
    }


def run_spike(scratch: Path, duration: int, mem_limit: str, cpus: str) -> dict[str, Any]:
    scratch.mkdir(parents=True, exist_ok=True)
    report: dict[str, Any] = {
        "image": IMAGE,
        "memory_limit": mem_limit,
        "cpus": cpus,
        "duration_seconds": duration,
        "probe_512m": probe_512m_boot(scratch),
    }
    dirs = prepare_dirs(scratch)
    meta_path = scratch / "meta.db"
    name = "erg-hub-ch-spike"
    t_total = time.monotonic()
    try:
        start_container(name, PORT, mem_limit, cpus, dirs)
        ok, boot_s, err = wait_clickhouse(PORT, timeout=30.0)
        if not ok:
            raise RuntimeError(f"ClickHouse 2G failed to boot: {err}")
        report["boot_seconds"] = round(boot_s, 2)
        report["seed"] = seed_clickhouse(PORT)
        seed_meta_sqlite(meta_path)
        report["meta_seed_bytes"] = meta_path.stat().st_size

        stats_before = read_container_stats(name, PORT)
        meta_db = sqlite3.connect(str(meta_path), timeout=30.0, check_same_thread=False)
        meta_db.execute("PRAGMA journal_mode=WAL")
        meta_db.execute("PRAGMA synchronous=NORMAL")

        state = RunState()
        stop = threading.Event()
        start_load = time.monotonic()
        deadline = start_load + duration
        samples: list[dict[str, Any]] = []
        closing_res: dict[str, Any] = {}
        backup_res: dict[str, Any] = {}
        pre_backup_snap: dict[str, Any] = {}

        def monitor() -> None:
            while not stop.is_set() and time.monotonic() < deadline:
                samples.append(read_container_stats(name, PORT))
                stop.wait(2.0)

        def delayed_closing() -> None:
            if not stop.wait(duration * 0.30):
                res = run_closing_delete(PORT, meta_db, state)
                res["finished_within_window"] = time.monotonic() <= deadline
                closing_res.update(res)

        def delayed_backup() -> None:
            if not stop.wait(duration * 0.60):
                with state.expected_lock:
                    pre_backup_snap["accepted_calls"] = state.accepted_calls
                pre_backup_snap["stats"] = read_container_stats(name, PORT)
                res = run_online_backup(PORT, meta_path, dirs["backups"])
                res["finished_within_window"] = time.monotonic() <= deadline
                backup_res.update(res)

        threads: list[threading.Thread] = [
            threading.Thread(target=monitor, daemon=True),
            threading.Thread(
                target=scorecard_worker, args=(PORT, meta_path, state, deadline, stop)
            ),
            threading.Thread(target=work_worker, args=(meta_db, meta_path, state, deadline, stop)),
            threading.Thread(target=delayed_closing),
            threading.Thread(target=delayed_backup),
        ]
        # 8 senders x 500 calls every 50 s (80 calls/s) + 2 senders x 50 calls every 5 s (20 calls/s)
        for sid in range(10):
            if sid < 8:
                bsize, interval, delay = 500, 50.0, sid * (50.0 / 8.0)
            else:
                bsize, interval, delay = 50, 5.0, 0.5 + (sid - 8) * 2.5
            threads.append(
                threading.Thread(
                    target=sender_worker,
                    args=(sid, bsize, interval, delay, PORT, meta_db, state, deadline, stop),
                )
            )
        for th in threads:
            th.start()
        for th in threads:
            th.join()
        actual_runtime = time.monotonic() - start_load
        stats_after = read_container_stats(name, PORT)

        final_calls, final_tokens = run_scorecard_once(PORT, meta_path)
        exact_totals = (final_calls == state.expected_selected_calls) and (
            final_tokens == state.expected_selected_tokens
        )
        recovery = run_recovery_check(PORT, meta_db, meta_path)
        meta_db.close()

        wbytes_delta = (stats_after.get("io_wbytes", 0) or 0) - (
            stats_before.get("io_wbytes", 0) or 0
        )
        pre_b_calls = pre_backup_snap.get("accepted_calls", 0)
        pre_b_wbytes = (pre_backup_snap.get("stats", {}).get("io_wbytes", 0) or 0) - (
            stats_before.get("io_wbytes", 0) or 0
        )
        ch_rss_peak = (
            max(
                (s.get("ch_resident", 0) or s.get("proc_rss", 0) or s.get("cgroup_anon", 0) or 0)
                for s in samples
            )
            if samples
            else 0
        )
        cg_anon_peak = max((s.get("cgroup_anon", 0) or 0) for s in samples) if samples else 0
        cg_peak = max((s.get("cgroup_peak", 0) or 0) for s in samples) if samples else 0
        harness_rss_peak = max((s.get("harness_rss", 0) or 0) for s in samples) if samples else 0
        max_parts = max((s.get("active_parts", 0) or 0) for s in samples) if samples else 0
        bytes_per_call = wbytes_delta / state.accepted_calls if state.accepted_calls else None
        pre_backup_bpc = pre_b_wbytes / pre_b_calls if pre_b_calls else None

        report["load"] = {
            "runtime_seconds": round(actual_runtime, 2),
            "offered_calls": state.offered_calls,
            "accepted_calls": state.accepted_calls,
            "accepted_batches": state.accepted_batches,
            "batch_failures": state.batch_failures,
            "sustained_calls_per_sec": round(state.accepted_calls / actual_runtime, 2),
            "batches": summarize(state.batch_latencies),
            "scorecards": {
                **summarize(state.scorecard_latencies),
                "failures": state.scorecard_failures,
            },
            "work_writes": summarize(state.work_write_latencies),
            "work_reads": summarize(state.work_read_latencies),
            "work_failures": state.work_failures,
            "closing": closing_res,
            "backup": backup_res,
            "exact_totals": exact_totals,
            "final_selected_calls": final_calls,
            "expected_selected_calls": state.expected_selected_calls,
            "recovery": recovery,
            "resources": {
                "ch_rss_peak_bytes": ch_rss_peak,
                "cgroup_anon_peak_bytes": cg_anon_peak,
                "cgroup_peak_bytes": cg_peak,
                "harness_rss_peak_bytes": harness_rss_peak,
                "combined_rss_peak_bytes": ch_rss_peak + harness_rss_peak,
                "io_wbytes_delta": wbytes_delta,
                "pre_backup_io_wbytes_delta": pre_b_wbytes,
                "pre_backup_disk_bytes_per_call": (
                    round(pre_backup_bpc, 1) if pre_backup_bpc is not None else None
                ),
                "disk_bytes_per_call": (
                    round(bytes_per_call, 1) if bytes_per_call is not None else None
                ),
                "max_active_parts": max_parts,
            },
        }
        report["total_spike_seconds"] = round(time.monotonic() - t_total, 2)
        return report
    finally:
        remove_container(name)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scratch", type=Path, required=True)
    parser.add_argument("--duration", type=int, default=300)
    parser.add_argument("--memory", default="2g")
    parser.add_argument("--cpus", default="0.5")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = run_spike(args.scratch, args.duration, args.memory, args.cpus)
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
