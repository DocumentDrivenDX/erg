#!/usr/bin/env python3
"""Run the ADR-005 hybrid gate on a synthetic ledger and real loopback HTTPS.

Adr mode seeds 9M FixedString(32) calls and 20k jobs into the ClickHouse hybrid
and serves that store. The 30-minute gate needs a quiet host (iowait under 15%
over 60 seconds and load under 4) and is not started by the unit tests. Smoke
and speed modes still use the SQLite store.
"""

import argparse
import concurrent.futures
import http.client
import json
import math
import os
import re
import shutil
import signal
import sqlite3
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import uuid
from collections import Counter
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from erg import (  # noqa: E402 - run against this checkout
    delivery_client,
    hub_calls,
    hub_fields,
    hub_http,
    hub_prices,
    hub_store,
    store,
    unified,
)
from erg import delivery_protocol as wire  # noqa: E402 - run against this checkout

os.environ["ERG_PRICE_LEDGER"] = str(ROOT / "erg/rate_card.json")

DAY = 86400
START = 1796083200
END = START + 30 * DAY
DISK_LIMIT = 48_000_000_000
START_FREE = 80_000_000_000
DISK_STOP = DISK_LIMIT - 1_000_000_000
FREE_FLOOR = 40_000_000_000
# ADR-005 combined RSS cap: 1350 MiB ClickHouse plus 186 MiB for the erg-hub process.
MEMORY_LIMIT = 1536 * 1024 * 1024
HUB_MEMORY_MAX = 186 * 1024 * 1024
# Smoke and speed still scope the SQLite hub at ADR-004's 512 MB.
SQLITE_MEMORY_MAX = 512_000_000
SEED_TIME_LIMIT = 45 * 60
# Consecutive failed resource probes tolerated before the monitor gives up.
PROBE_RETRIES = 3
# The gate needs one daily closing that deletes at least this many calls.
GATE_MIN_DELETED = 30_000
# The gate requires senders to offer about 100 calls a second and every offered
# call to come back accepted. Counting acknowledged against offered catches any partial
# shortfall, and gating the rounded offered rate catches runs that stalled below pace.
GATE_OFFERED_RATE = 100
# The slowest 1% of batches must stay under 5 s and the slowest 5% of scorecards and of
# work requests under 2 s. ADR-005 replaces the 512 MB and 1 GB journal bars with the
# combined RSS cap, pre-backup disk writes under 5 KB/call, and a bounded part count.
# The journal size stays recorded and is not gated. Quiet-host bars are for the caller.
GATE_BATCH_SECONDS = 5
GATE_REQUEST_SECONDS = 2
GATE_WAL_BYTES = 1_000_000_000
GATE_WRITE_BYTES_PER_CALL = 5 * 1024
GATE_MAX_ACTIVE_PARTS = 3000
QUIET_IOWAIT_PERCENT = 15
QUIET_LOAD = 4
HYBRID_CHUNK = 20_000
RECOVERY_CHECKS = ("mid_batch", "closing", "backup_restore")
SNAPSHOT_KEYS = ("calls", "jobs", "reviews", "positions", "late_calls")
# Seed data older than the retention window, so the gate's closing has calls to delete.
OLD_CALLS = 40_000
OLD_SESSIONS = 40
OLD_SESSION_BASE = 500_000_000
OLD_CALL_BASE = 900_000_000_000
# Seconds an unfinished backup or closing pass may outlive the request to end serving.
# ADR-004 wants both passes inside the measured load; the grace exists only so a late
# result and error still reach disk. Anything finishing after serving stops is recorded
# as an overrun and fails the gate instead of passing on its deletion count alone.
BACKUP_GRACE = 240
CLOSING_GRACE = 600
SHUTDOWN_WAIT = BACKUP_GRACE + CLOSING_GRACE + 60
SEED_MACHINE = str(uuid.UUID(int=1, version=4))
TOKENS = dict(fresh_in=12, cache_read=3, cache_write=0, out=5, reasoning=0)
MODEL = "gpt-5.5"


@dataclass(frozen=True)
class Workload:
    calls: int = 9_000_000
    jobs: int = 20_000
    selected: int = 5_000
    seconds: int = 1800
    # ADR-004's release gate: ten computers offer 100 calls a second between them,
    # eight in large resend-shaped batches and two in small ones.
    senders: int = 10
    batch: int = 500
    pairs_per_minute: int = 10
    score_interval: float = 10
    rate: float = 100  # Calls offered per second by all senders, or 0 for as fast as possible.
    backup: bool = True
    free_at_start: int = START_FREE
    small_senders: int = 2
    small_batch: int = 50


def sender_batches(profile):
    """Batch size per computer: the last ``small_senders`` send the small batches."""
    small = min(profile.small_senders, profile.senders)
    return [
        profile.small_batch if index >= profile.senders - small else profile.batch
        for index in range(profile.senders)
    ]


def sender_interval(profile, sender_number):
    """Seconds between this computer's batches so all senders offer profile.rate together."""
    if not profile.rate:
        return 0.0
    return sender_batches(profile)[sender_number] * profile.senders / profile.rate


CALLS_PER_JOB = 50
LOOSE_SESSIONS = 17_000
SPEED_CHECK = (
    Workload(
        2_700_000,
        seconds=600,
        senders=8,
        small_senders=0,
        batch=50,
        pairs_per_minute=0,
        score_interval=60,
        rate=10,
        backup=False,
        free_at_start=45_000_000_000,
    ),
    Workload(
        2_700_000,
        seconds=300,
        senders=8,
        small_senders=0,
        batch=50,
        pairs_per_minute=0,
        score_interval=60,
        rate=50,
        backup=False,
        free_at_start=45_000_000_000,
    ),
)


@dataclass
class Sample:
    elapsed: float
    result: object = None
    error: str = ""
    completed: float = 0.0


def opaque(number):
    return str(uuid.UUID(int=number))


def session(number):
    return opaque(10_000_000_000 + number)


def call(number, session_number):
    return dict(
        t="llm",
        uid="x:" + opaque(number),
        ts=START + number % (30 * DAY),
        tool="codex",
        session=session(session_number),
        model=MODEL,
        kind="main",
        **TOKENS,
    )


def clickhouse_url():
    return os.environ.get("ERG_CLICKHOUSE_URL") or "http://127.0.0.1:18123"


def host_is_quiet(load1, iowait):
    """True when one sample is under the quiet-host bars. The gate does not sleep here."""
    return load1 < QUIET_LOAD and iowait < QUIET_IOWAIT_PERCENT


def hybrid_call_row(number, session_id, computer, model, ts, ver):
    """One FixedString(32) calls row. The hash is the raw 32-byte digest, not hex text."""
    from erg.hub_clickhouse import CallRow

    event = call(number, 0)
    return CallRow(
        call_key=hub_calls.call_key(event["tool"], event["uid"]),
        computer=int(computer),
        generation=1,
        revision=int(ver),
        ver=int(ver),
        content_hash=int(number).to_bytes(32, "big"),
        session=int(session_id),
        ts=int(ts),
        model=int(model),
        kind=None,
        usage_kind=None,
        fresh_in=TOKENS["fresh_in"],
        cache_read=TOKENS["cache_read"],
        cache_write=TOKENS["cache_write"],
        out=TOKENS["out"],
        reasoning=TOKENS["reasoning"],
        cache_write_5m=None,
        cache_write_1h=None,
        apart=0,
        is_deleted=0,
    )


def compare_snapshot(expected, actual):
    expected = expected or {}
    actual = actual or {}
    return [key for key in SNAPSHOT_KEYS if expected.get(key) != actual.get(key)]


def recovery_report(checks):
    checks = checks or {}
    report = {}
    for name in RECOVERY_CHECKS:
        item = checks.get(name)
        if not isinstance(item, dict) or "expected" not in item or "actual" not in item:
            report[name] = {"matched": False, "error": "missing"}
            continue
        mismatches = compare_snapshot(item["expected"], item["actual"])
        report[name] = {"matched": not mismatches, "mismatches": mismatches}
    return report


def recovery_stop(report):
    """Why kill/restore recovery failed, or None when every check matched."""
    if not report:
        return "kill/restore recovery was not recorded (mid_batch)"
    for name in RECOVERY_CHECKS:
        item = report.get(name) or {}
        if item.get("matched"):
            continue
        detail = item.get("error") or ", ".join(item.get("mismatches") or []) or "missing"
        return f"{name} recovery did not match the uninterrupted hub ({detail})"
    return None


def seeded_session(number, profile):
    """Give every job its share of calls. The rest belong to sessions that no job lists."""
    index = number - 1
    if index < profile.jobs * CALLS_PER_JOB:
        return index % profile.jobs
    return profile.jobs + index % LOOSE_SESSIONS


def new_session(number, profile):
    """A quarter of the new calls belong to jobs in the scorecard's period."""
    if number % 4 == 0:
        return number // 4 % profile.selected
    return profile.jobs + number % LOOSE_SESSIONS


def work_pair(number, selected):
    start = START + number if selected else END + number
    job_id = opaque(20_000_000_000 + number)
    link = dict(tool="codex", session=session(number))
    return [
        dict(
            type="job",
            job_id=job_id,
            revision=1,
            agent="codex",
            model=MODEL,
            started_at=start,
            finished_at=start + 60,
            outcome="finished",
            sessions=[link],
        ),
        dict(
            type="review",
            job_id=job_id,
            round=1,
            revision=1,
            verdict="pass",
            reviewed_at=start + 90,
        ),
    ]


class DiskStop(RuntimeError):
    def __init__(self, used, free):
        super().__init__("disk safety stop")
        self.used = used
        self.free = free


def free_space(directory):
    free = shutil.disk_usage(directory).free
    if free < FREE_FLOOR:
        raise DiskStop(None, free)
    return free


def disk_sample(directory, shared=False):
    free = free_space(directory)
    if shared:
        # A reflinked seed shares extents with the live ledger. Count those extents once.
        output = subprocess.run(
            ["btrfs", "filesystem", "du", "--summarize", "--raw", str(directory)],
            check=True,
            capture_output=True,
            text=True,
            timeout=5,
        ).stdout
        fields = output.splitlines()[-1].split()
        used = int(fields[1]) + int(fields[2])
    else:
        used = 0
        for path in directory.iterdir():
            try:
                used += path.stat().st_blocks * 512
            except FileNotFoundError:
                continue
    if used >= DISK_STOP:
        raise DiskStop(used, free)
    return used, free


def write_bytes(pid="self"):
    fields = Path(f"/proc/{pid}/io").read_text().splitlines()
    return next(int(line.split()[1]) for line in fields if line.startswith("write_bytes:"))


BULK_BATCH = 50_000


class SeedStop(RuntimeError):
    pass


def seed_usage(db, computer, card, events, first=1):
    """Store invented records through the hub's own writer, without the wire format."""
    pending = []
    for revision, event in enumerate(events, first):
        digest = unified.normalize(SEED_MACHINE, event)[5]
        pending.append(((1, revision, bytes.fromhex(digest)), event, None))
    hub_calls.Writer(db, computer, card).apply(pending)


def seed_work(db, profile, computer, card, budget):
    for start in range(0, profile.jobs, 250):
        budget()
        ids = range(start, min(start + 250, profile.jobs))
        with db:
            seed_usage(
                db,
                computer,
                card,
                (
                    dict(
                        t="session",
                        uid="codex:" + session(index),
                        ts=START,
                        tool="codex",
                        session=session(index),
                        kind="main",
                    )
                    for index in ids
                ),
            )
        hub_store.accept_work(db, [r for i in ids for r in work_pair(i, i < profile.selected)])


def seed_receipts(db, computer, first, stop):
    db.executemany(
        "INSERT INTO receipts VALUES(?,1,?,?,?,?)",
        (
            (computer, os.urandom(16), os.urandom(32), seq, min(seq + wire.MAX_ITEMS, stop) - 1)
            for seq in range(first, stop, wire.MAX_ITEMS)
        ),
    )


def seed_old_calls(db, computer, card, budget, profile):
    """Store calls past the retention window, so one closing deletes them during a run."""
    old_ts = int(time.time()) - hub_store.RETENTION_SECONDS - DAY
    for first in range(1, OLD_CALLS + 1, BULK_BATCH):
        budget()
        stop = min(first + BULK_BATCH, OLD_CALLS + 1)
        with db:
            seed_usage(
                db,
                computer,
                card,
                (
                    dict(
                        call(OLD_CALL_BASE + seq, OLD_SESSION_BASE + seq % OLD_SESSIONS),
                        ts=old_ts,
                    )
                    for seq in range(first, stop)
                ),
                profile.calls + first,
            )
            seed_receipts(db, computer, profile.calls + first, profile.calls + stop)


def _seed_sessions(meta, db, profile):
    sessions = {}
    for number in range(profile.jobs + LOOSE_SESSIONS):
        sessions[number] = meta.ensure_session(db, "codex", session(number))
    for offset in range(OLD_SESSIONS):
        number = OLD_SESSION_BASE + offset
        sessions[number] = meta.ensure_session(db, "codex", session(number))
    return sessions


def _insert_call_chunks(client, rows_for, first, count, label, budget):
    for start in range(first, first + count, HYBRID_CHUNK):
        budget()
        stop = min(start + HYBRID_CHUNK, first + count)
        client.insert_calls(
            list(rows_for(start, stop)), async_insert=True, query_id=f"{label}{start}"
        )
        if (stop - 1) % 500_000 == 0:
            print(f"seeded {stop - 1:,} calls", file=sys.stderr, flush=True)


def seed_hybrid(directory, profile, budget, opening, started):
    """Seed meta.db plus FixedString(32) calls. Old calls sit on sessions with no job."""
    from erg.hub_hybrid import HybridStore

    path = directory / "hub.db"
    card = hub_prices.load()
    client = _clickhouse_client(clickhouse_url())
    hybrid = HybridStore(path, client, card=card)
    try:
        hybrid.initialize(card)
        meta = hybrid.meta
        with meta.write() as db:
            model = meta.ensure_model(db, MODEL, card)
            computer = db.execute(
                "INSERT INTO computers(machine,generation,delivered_through) VALUES(?,1,?)",
                (SEED_MACHINE, profile.calls + OLD_CALLS),
            ).lastrowid
            sessions = _seed_sessions(meta, db, profile)
            db.execute(
                "INSERT INTO hub_state(id,next_ver) VALUES(1,?) "
                "ON CONFLICT(id) DO UPDATE SET next_ver=excluded.next_ver",
                (OLD_CALL_BASE + OLD_CALLS + 1,),
            )

        old_ts = int(time.time()) - hub_store.RETENTION_SECONDS - DAY

        def live_rows(start, stop):
            for number in range(start, stop):
                yield hybrid_call_row(
                    number,
                    sessions[seeded_session(number, profile)],
                    computer,
                    model,
                    call(number, 0)["ts"],
                    number,
                )

        def old_rows(start, stop):
            for seq in range(start, stop):
                number = OLD_CALL_BASE + seq
                yield hybrid_call_row(
                    number,
                    sessions[OLD_SESSION_BASE + seq % OLD_SESSIONS],
                    computer,
                    model,
                    old_ts,
                    number,
                )

        _insert_call_chunks(client, live_rows, 1, profile.calls, "seed", budget)
        _insert_call_chunks(client, old_rows, 1, OLD_CALLS, "old", budget)
        client.command(f"SYSTEM FLUSH ASYNC INSERT QUEUE {client.database}.{client.table}")
        for start in range(0, profile.jobs, 200):
            budget()
            ids = range(start, min(start + 200, profile.jobs))
            records = [
                record for number in ids for record in work_pair(number, number < profile.selected)
            ]
            meta.accept_work(records)
    finally:
        hybrid.close()
    with path.open("rb") as ledger:
        os.fsync(ledger.fileno())
    size, free = budget()
    return dict(
        calls=profile.calls,
        jobs=profile.jobs,
        old=OLD_CALLS,
        allocated=size,
        file_bytes=path.stat().st_size,
        free=free,
        seconds=round(time.monotonic() - started, 3),
        write_bytes=write_bytes() - opening,
        store="hybrid",
    )


def seed_bulk(directory, profile, hybrid=False):
    opening = write_bytes()
    started = time.monotonic()
    time_limit = max(60, SEED_TIME_LIMIT * profile.calls / Workload.calls)

    def budget():
        used, free = disk_sample(directory)
        if time.monotonic() - started > time_limit:
            raise SeedStop(f"seed stopped after {time_limit:.0f} seconds")
        return used, free

    if hybrid:
        return seed_hybrid(directory, profile, budget, opening, started)
    os.environ["SQLITE_TMPDIR"] = str(directory)
    path = directory / "hub.db"
    card = hub_prices.load()
    hub_store.initialize(path, card)
    with closing(hub_store.connect(path)) as db:
        # The seed is disposable. Restore WAL before the server opens the measured store.
        db.execute("PRAGMA journal_mode=OFF")
        db.execute("PRAGMA synchronous=OFF")
        db.execute("PRAGMA cache_size=-3145728")
        with db:
            computer = db.execute(
                "INSERT INTO computers(machine,generation,delivered_through) VALUES(?,1,?)",
                (SEED_MACHINE, profile.calls),
            ).lastrowid
        seed_work(db, profile, computer, card, budget)
        for first in range(1, profile.calls + 1, BULK_BATCH):
            budget()
            stop = min(first + BULK_BATCH, profile.calls + 1)
            with db:
                seed_usage(
                    db,
                    computer,
                    card,
                    (call(seq, seeded_session(seq, profile)) for seq in range(first, stop)),
                    first,
                )
                seed_receipts(db, computer, first, stop)
            if (stop - 1) % 500_000 == 0:
                print(f"seeded {stop - 1:,} calls", file=sys.stderr, flush=True)
        seed_old_calls(db, computer, card, budget, profile)
        with db:
            db.execute(
                "UPDATE computers SET delivered_through=? WHERE id=?",
                (profile.calls + OLD_CALLS, computer),
            )
        db.execute("PRAGMA journal_mode=WAL")
    with path.open("rb") as ledger:
        os.fsync(ledger.fileno())
    size, free = budget()
    return dict(
        calls=profile.calls,
        jobs=profile.jobs,
        old=OLD_CALLS,
        allocated=size,
        file_bytes=path.stat().st_size,
        free=free,
        seconds=round(time.monotonic() - started, 3),
        write_bytes=write_bytes() - opening,
    )


def fixture(directory, profile):
    tls = directory / "openssl.cnf"
    tls.write_text(
        "[req]\ndistinguished_name=dn\nx509_extensions=server\nprompt=no\n"
        "[dn]\nCN=127.0.0.1\n[server]\nsubjectAltName=IP:127.0.0.1\n"
    )
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-config",
            str(tls),
            "-keyout",
            str(directory / "key.pem"),
            "-out",
            str(directory / "cert.pem"),
        ],
        check=True,
        capture_output=True,
    )
    senders = [
        dict(
            token=os.urandom(32).hex(),
            enrollment_id=hub_fields.new_machine_id(),
            installation_id=hub_fields.new_machine_id(),
            destination_generation="1",
        )
        for _ in range(profile.senders)
    ]
    settings = dict(senders=senders, dispatcher=os.urandom(32).hex())
    (directory / "fixture.json").write_text(json.dumps(settings))
    return settings


def _terminate_backup(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def _backup_started(directory):
    backup_dir = directory / "backups"
    try:
        return any(path.name.startswith((".hub-backup-", "hub-")) for path in backup_dir.iterdir())
    except OSError:
        return False


def backup(directory, finished, stop, scratch, shared, serving=None):
    def finish(report):
        # A copy completing after serving stopped overran the load; the flag travels
        # with every report so the gate can tell a during-load pass from a late one.
        if serving is not None:
            report["overrun"] = serving.is_set()
        finished.write_text(json.dumps(report))

    try:
        if stop.is_set():
            raise RuntimeError("backup interrupted")
        env = os.environ.copy()
        existing = env.get("PYTHONPATH")
        env["PYTHONPATH"] = f"{ROOT}{os.pathsep}{existing}" if existing else str(ROOT)
        command = [
            sys.executable,
            "-m",
            "erg.cli",
            "hub",
            "backup",
            "--database",
            str(directory / "hub.db"),
            "--backup-dir",
            str(directory / "backups"),
        ]
        proc = subprocess.Popen(
            command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env
        )
        try:
            next_time = 0.0
            while True:
                if stop.is_set():
                    raise RuntimeError("backup interrupted")
                free_space(scratch)
                now = time.monotonic()
                # A multi-second shared-tree walk sampled often starves the copy under the
                # hub's CPU quota; the monitor walks the tree on its own cadence, so this
                # samples rarely and only guards the disk stop with enough promptness.
                if now >= next_time:
                    try:
                        disk_sample(scratch, shared)
                    except subprocess.SubprocessError:
                        # A walk that outruns its timeout skips this sample; the free-space
                        # floor above still guards the copy and the monitor samples on its own.
                        pass
                    next_time = now + 15.0
                if proc.poll() is not None:
                    break
                stop.wait(0.1)
        except BaseException:
            _terminate_backup(proc)
            raise
        stdout, stderr = proc.communicate()
        if proc.returncode:
            detail = (stderr or stdout or f"erg hub backup exited with {proc.returncode}").strip()
            raise RuntimeError(detail)
        details = json.loads(stdout)
        if (directory / "hybrid.json").is_file():
            snap = hybrid_snapshot(directory)
            details["snapshot"] = {key: snap[key] for key in SNAPSHOT_KEYS}
        finish({"ok": True, **details})
    except DiskStop as error:
        finish({"ok": False, "error": "disk safety stop", "disk": error.used, "free": error.free})
        stop.set()
    except (OSError, ValueError, RuntimeError, sqlite3.Error, subprocess.SubprocessError) as error:
        report = dict(
            ok=False,
            error=type(error).__name__,
            message=str(error),
            traceback=traceback.format_exc(),
        )
        finish(report)
        print(
            f"backup failed: {report['error']}: {report['message']}\n{report['traceback']}",
            file=sys.stderr,
            flush=True,
        )


def count_calls(path):
    with closing(store.open_readonly(str(path))) as db:
        return db.execute("SELECT count(*) FROM calls").fetchone()[0]


def expired_count(path, cutoff):
    """Count calls past the retention cutoff; live traffic never adds rows here."""
    directory = Path(path).parent
    if (directory / "hybrid.json").is_file():
        return _hybrid_expired_count(directory, cutoff)
    with closing(store.open_readonly(str(path))) as db:
        return db.execute("SELECT count(*) FROM calls WHERE ts<?", (cutoff,)).fetchone()[0]


def finish_backups(timer, stop, grace):
    """Cancel a timer, let an in-flight copy finish, interrupt only after ``grace``."""
    timer.cancel()
    timer.join(timeout=grace)
    stop.set()
    timer.join()


def closing_pass(http, directory, load_over):
    """One ADR-004 daily closing during the load, reported with its deletion count."""
    try:
        # Live senders keep inserting while the closing scans, so a whole-table
        # difference would subtract their arrivals from the deletion count.
        cutoff = int(time.time()) - hub_store.RETENTION_SECONDS
        before = expired_count(directory / "hub.db", cutoff)
        outcome = http.run_daily_closing()
        report = dict(
            outcome,
            ok=True,
            deleted=before - expired_count(directory / "hub.db", cutoff),
            overrun=load_over.is_set(),
        )
    except (OSError, ValueError, RuntimeError, sqlite3.Error) as error:
        report = {
            "ok": False,
            "error": type(error).__name__,
            "message": str(error),
            "traceback": traceback.format_exc(),
            "overrun": load_over.is_set(),
        }
        print(
            f"daily closing failed: {report['error']}: {report['message']}\n{report['traceback']}",
            file=sys.stderr,
            flush=True,
        )
    (directory / "closing.json").write_text(json.dumps(report))
    print(f"daily closing: {json.dumps(report)}", file=sys.stderr, flush=True)


def gate_stop(closing, backup):
    """Why the ADR-004 gate fails, or None when every check holds.

    The closing must run inside the measured load: an interrupted pass or one that
    overruns the window fails the gate even when it deleted enough calls. The backup
    must exist and pass its own quick check, and neither pass may outlive the load;
    a missing report or a failed check fails the gate just like an overrun does.
    """
    closing = closing or {}
    if closing.get("skip_reason") == "stopped":
        return "daily closing was interrupted before the load ended"
    if closing.get("overrun"):
        return "daily closing finished after the load ended"
    deleted = closing.get("deleted", 0)
    if deleted < GATE_MIN_DELETED:
        return f"daily closing deleted {deleted:,} calls, fewer than {GATE_MIN_DELETED:,}"
    backup = backup or {}
    if not backup:
        return "the backup never finished; no backup report exists"
    if not backup.get("ok"):
        detail = backup.get("message") or backup.get("error") or "unknown error"
        return f"backup failed its check: {detail}"
    if backup.get("overrun"):
        return "backup finished after the load ended"
    return None


def run_gate(result):
    """Why the measured run itself fails, past the closing and backup checks.

    Totals must be exact afterwards and every scorecard answer must match the merged
    expectation, so a batch may get a 503 and be resent but every scorecard and work
    request must be answered. Every call the senders offered must have been accepted,
    and the offered pace must hold at about 100 calls/s. The slowest tail of batches,
    scorecards and work requests must stay under its limit. ADR-005 gates combined RSS
    (hub VmHWM plus ClickHouse MemoryResident), pre-backup disk writes, active parts,
    and kill/restore recovery. The cgroup peak includes page cache and stays evidence
    only, as does the SQLite journal size. A figure the run never recorded fails just
    like an exceeded limit. Only an adr-mode run reaches these checks.
    """
    if not result["totals"]["exact"]:
        return "totals were not exact after the load"
    if not result["exact_scorecards"]:
        return "the scorecard answers did not match the expected totals"
    for kind in ("scorecards", "work"):
        unanswered = sum(result[kind]["failures"].values())
        if unanswered:
            return f"{unanswered:,} {kind} requests went unanswered"
    accepted = result.get("acknowledged")
    offered = result.get("offered")
    runtime = result.get("runtime")
    if accepted is None or offered is None or not runtime:
        return "the run did not record its offered calls, accepted calls, and runtime"
    offered_rate = round(offered / runtime)
    if offered_rate < GATE_OFFERED_RATE:
        return (
            f"calls were offered at {offered_rate} a second, "
            f"fewer than the required {GATE_OFFERED_RATE}"
        )
    if accepted < offered:
        return f"{offered - accepted:,} of the {offered:,} offered calls were never accepted"
    for field, percent, limit in (
        ("batches", 1, GATE_BATCH_SECONDS),
        ("scorecards", 5, GATE_REQUEST_SECONDS),
        ("work", 5, GATE_REQUEST_SECONDS),
    ):
        summary = result.get(field) or {}
        if summary.get("unaccepted_tail") or summary.get("unaccepted_batches"):
            return f"the slowest {percent}% of {field} included unaccepted batches"
        slowest = summary.get("percentile")
        if slowest is None:
            return f"the run did not record the slowest {percent}% of {field}"
        if slowest >= limit:
            return f"the slowest {percent}% of {field} took {slowest} s, not under {limit} s"
    combined = result.get("combined_rss")
    per_call = result.get("pre_backup_bytes_per_call")
    parts = result.get("active_parts")
    parts_errors = result.get("parts_errors")
    if combined is None or per_call is None or parts is None or parts_errors is None:
        return (
            "the run did not record its combined memory, pre-backup disk writes, and active parts"
        )
    if combined >= MEMORY_LIMIT:
        return f"combined RSS peaked at {combined:,} bytes, not under {MEMORY_LIMIT:,}"
    if per_call >= GATE_WRITE_BYTES_PER_CALL:
        return (
            f"pre-backup disk writes were {per_call} bytes per call, "
            f"not under {GATE_WRITE_BYTES_PER_CALL}"
        )
    if parts_errors:
        return f"ClickHouse reported {parts_errors:,} too-many-parts errors"
    if parts >= GATE_MAX_ACTIVE_PARTS:
        return f"active parts peaked at {parts:,}, not under {GATE_MAX_ACTIVE_PARTS:,}"
    recovery = recovery_stop(result.get("recovery"))
    if recovery:
        return recovery
    return None


def serve(directory, seconds, shared, with_backup, hybrid=False, recover=False):
    scratch = directory.parent if shared else directory
    settings = json.loads((directory / "fixture.json").read_text())
    os.environ["SQLITE_TMPDIR"] = str(directory)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(directory / "cert.pem", directory / "key.pem")
    grants = {
        item["token"]: hub_http.Grant("send", item["enrollment_id"], item["installation_id"], 1)
        for item in settings["senders"]
    }
    grants[settings["dispatcher"]] = hub_http.Grant("dispatcher")
    stop = threading.Event()
    backend = None
    if hybrid or (directory / "hybrid.json").is_file():
        backend = _hybrid_backend(directory)
    with hub_http.Server(
        ("127.0.0.1", 0), directory / "hub.db", context, grants, backend=backend
    ) as http:

        def stop_server(*_):
            # Ending serving must not cut short an in-flight backup or closing pass;
            # the finally block lets them finish and interrupts only after a grace.
            # A pass finishing here overran the load and is recorded as such.
            threading.Thread(target=http.shutdown).start()

        signal.signal(signal.SIGTERM, stop_server)
        # Set the moment serving ends: passes still running then overran the load.
        load_over = threading.Event()
        start_backup = threading.Timer(
            seconds / 2,
            backup,
            args=(directory, directory / "backup.json", stop, scratch, shared, load_over),
        )
        if with_backup and not recover:
            start_backup.start()
        # Start the closing well before halfway so a slow scan still finishes inside the
        # measured window, leaving the backup's own half-window uncontended by both.
        # A recovery reopen must not close or copy again; it only proves the store restarts.
        start_closing = threading.Timer(
            seconds * 0.35, closing_pass, args=(http, directory, load_over)
        )
        if not recover:
            start_closing.start()
        (directory / "ready.json").write_text(
            json.dumps({"port": http.server_port, "pid": os.getpid()})
        )
        try:
            http.serve_forever(poll_interval=0.05)
        finally:
            load_over.set()
            start_closing.cancel()
            start_closing.join(timeout=CLOSING_GRACE)
            finish_backups(start_backup, stop, BACKUP_GRACE)


def request(action):
    start = time.monotonic()
    try:
        result = action()
        end = time.monotonic()
        return Sample(end - start, result, completed=end)
    except (OSError, ValueError, http.client.HTTPException) as error:
        code = getattr(error, "code", None)
        reason = getattr(error, "reason", None) or (
            f"http_{code}" if code else type(error).__name__
        )
        end = time.monotonic()
        return Sample(end - start, error=reason, completed=end)


def usage(client, enrollment, profile, sender_number, deadline, stop):
    samples = []
    batch_times = []
    offered = 0
    first = 1
    size = sender_batches(profile)[sender_number]
    interval = sender_interval(profile, sender_number)
    due = time.monotonic() + sender_number * interval / profile.senders
    while time.monotonic() < deadline and not stop.is_set():
        if interval:
            if due >= deadline or stop.wait(max(0, due - time.monotonic())):
                break
            due += interval
        items = []
        for offset in range(size):
            seq = first + offset
            number = profile.calls + 1 + (seq - 1) * profile.senders + sender_number
            event = call(number, new_session(number, profile))
            row = unified.normalize(enrollment["installation_id"], event)
            record = dict(
                record_id=row[0],
                record_revision=seq,
                record_kind="usage_evidence",
                body=dict(
                    schema_version=1,
                    machine=row[1],
                    kind=row[2],
                    ts=row[3],
                    payload=json.loads(row[4]),
                    content_hash=row[5],
                ),
            )
            items.extend(wire.record_items(record, seq))
        raw = wire.batch(enrollment, items)
        digest = wire.digest(raw)
        # A batch may get a 503 and be resent: time it from its first send until it is
        # accepted, retries included. A batch never accepted counts as over the limit.
        started = None
        completed = None
        while time.monotonic() < deadline and not stop.is_set():
            if started is None:
                started = time.monotonic()
            sample = request(
                lambda: client.submit(raw, digest, sent_at=int(time.time()), version="load")
            )
            samples.append(sample)
            if sample.result is not None:
                sequences = list(range(first, first + size))
                if (
                    sample.result.get("batch_sha256") != digest
                    or sample.result.get("accepted_delivery_seqs") != sequences
                ):
                    raise RuntimeError("invalid batch receipt")
                first += size
                completed = sample.completed
                break
            stop.wait(0.05)
        offered += size
        batch_times.append(completed - started if completed is not None else math.inf)
    return samples, batch_times, offered, first - 1


def paced(action, interval, until, stop):
    samples = []
    start = time.monotonic()
    if not interval:
        return samples
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        index = 0
        while start + index * interval < until:
            if stop.wait(max(0, start + index * interval - time.monotonic())):
                break
            samples.append(pool.submit(request, lambda n=index: action(n)))
            index += 1
        return [future.result() for future in samples]


def scope_command(directory, seconds, shared, with_backup, hybrid=False, recover=False):
    # The hybrid hub process is 186 MiB inside the 1.5 GB combined cap. ClickHouse
    # keeps its own 1350 MiB unit. Smoke and speed keep the 512 MB SQLite scope.
    memory = HUB_MEMORY_MAX if hybrid else SQLITE_MEMORY_MAX
    return [
        "systemd-run",
        "--user",
        "--scope",
        "--quiet",
        "-p",
        "CPUQuota=50%",
        "-p",
        f"MemoryMax={memory}",
        "-p",
        "MemorySwapMax=0",
        sys.executable,
        str(Path(__file__).resolve()),
        "--serve",
        str(directory),
        "--seconds",
        str(seconds),
        *(("--shared",) if shared else ()),
        *(("--backup",) if with_backup else ()),
        *(("--hybrid",) if hybrid else ()),
        *(("--recover",) if recover else ()),
    ]


def ready(process, directory):
    marker = directory / "ready.json"
    for _ in range(300):
        if process.poll() is not None:
            raise RuntimeError("hub exited during startup")
        if marker.exists():
            try:
                return json.loads(marker.read_text())
            except json.JSONDecodeError:
                pass
        time.sleep(0.1)
    raise RuntimeError("hub startup timed out")


def _hybrid_url(directory):
    marker = directory / "hybrid.json"
    if not marker.is_file():
        return None
    data = json.loads(marker.read_text())
    url = data.get("url") if isinstance(data, dict) else None
    if not url:
        raise RuntimeError("hybrid.json has no ClickHouse url")
    return url


def _cell(value):
    if value is None or value in ("", "\\N"):
        return 0
    return int(float(value))


def _clickhouse_client(url):
    from erg.hub_clickhouse import ClickHouseClient

    return ClickHouseClient(url)


def _hybrid_backend(directory):
    from erg.hub_hybrid import HybridStore

    url = _hybrid_url(directory) or clickhouse_url()
    if not (directory / "hybrid.json").is_file():
        (directory / "hybrid.json").write_text(json.dumps({"url": url}))
    return HybridStore(directory / "hub.db", _clickhouse_client(url))


def _clickhouse_probe(directory):
    """ClickHouse RSS, active parts, and TOO_MANY_PARTS. Raises so the monitor retries."""
    url = _hybrid_url(directory)
    if url is None:
        return {}
    try:
        client = _clickhouse_client(url)
        try:
            rss_rows = client.query_tsv(
                "SELECT value FROM system.asynchronous_metrics WHERE metric = 'MemoryResident'"
            )
            parts_rows = client.query_tsv(
                "SELECT count() FROM system.parts WHERE database = "
                f"'{client.database}' AND table = '{client.table}' AND active"
            )
            error_rows = client.query_tsv(
                "SELECT value FROM system.errors WHERE name = 'TOO_MANY_PARTS'"
            )
        finally:
            client.close()
    except (OSError, ValueError):
        raise
    except Exception as error:
        raise OSError(f"ClickHouse probe failed: {error}") from error
    if not rss_rows or not rss_rows[0] or rss_rows[0][0] in ("", "\\N"):
        raise ValueError("ClickHouse did not report MemoryResident")
    if not parts_rows or not parts_rows[0] or parts_rows[0][0] in ("", "\\N"):
        raise ValueError("ClickHouse did not report active parts")
    errors = 0
    if error_rows and error_rows[0] and error_rows[0][0] not in ("", "\\N"):
        errors = int(float(error_rows[0][0]))
    return dict(
        clickhouse_rss=_cell(rss_rows[0][0]),
        active_parts=_cell(parts_rows[0][0]),
        parts_errors=errors,
    )


def _meta_counts(directory):
    path = (directory / "hub.db").resolve()
    db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=30)
    try:
        jobs = db.execute("SELECT count(*) FROM hub_jobs").fetchone()[0]
        reviews = db.execute("SELECT count(*) FROM hub_reviews").fetchone()[0]
        positions = db.execute(
            "SELECT coalesce(sum(delivered_through),0) FROM computers WHERE machine<>?",
            (SEED_MACHINE,),
        ).fetchone()[0]
        late = db.execute("SELECT calls FROM late_calls WHERE id=1").fetchone()
    finally:
        db.close()
    return dict(
        jobs=jobs,
        reviews=reviews,
        positions=positions,
        late_calls=late[0] if late else 0,
    )


def hybrid_snapshot(directory):
    """Calls and meta totals for one hybrid directory. Raises if ClickHouse does not answer."""
    url = _hybrid_url(directory) or clickhouse_url()
    try:
        client = _clickhouse_client(url)
        try:
            rows = client.query_tsv(
                "SELECT count(), sum(fresh_in), sum(cache_read), sum(cache_write), sum(out) "
                f"FROM {client.database}.{client.table} FINAL WHERE is_deleted = 0"
            )
        finally:
            client.close()
    except (OSError, ValueError, RuntimeError):
        raise
    except Exception as error:
        raise RuntimeError(f"ClickHouse snapshot failed: {error}") from error
    cells = rows[0] if rows else ()
    snap = _meta_counts(directory)
    snap.update(
        calls=_cell(cells[0] if len(cells) > 0 else 0),
        fresh_in=_cell(cells[1] if len(cells) > 1 else 0),
        cache_read=_cell(cells[2] if len(cells) > 2 else 0),
        cache_write=_cell(cells[3] if len(cells) > 3 else 0),
        out=_cell(cells[4] if len(cells) > 4 else 0),
    )
    return snap


def _hybrid_expired_count(directory, cutoff):
    url = _hybrid_url(directory)
    if not url:
        raise RuntimeError("hybrid.json has no ClickHouse url")
    try:
        client = _clickhouse_client(url)
        try:
            rows = client.query_tsv(
                "SELECT count() FROM "
                f"{client.database}.{client.table} FINAL "
                f"WHERE ts < {int(cutoff)} AND is_deleted = 0"
            )
        finally:
            client.close()
    except (OSError, ValueError, RuntimeError):
        raise
    except Exception as error:
        raise RuntimeError(f"ClickHouse expired count failed: {error}") from error
    if not rows or not rows[0]:
        return 0
    return _cell(rows[0][0])


def resources(directory, pid):
    proc = Path("/proc") / str(pid)
    status = (proc / "status").read_text().splitlines()
    rss = next(int(line.split()[1]) * 1024 for line in status if line.startswith("VmRSS:"))
    # VmHWM is the kernel-tracked peak resident set, so a spike between samples cannot
    # slip past the gate the way a VmRSS sample can.
    hwm = next(int(line.split()[1]) * 1024 for line in status if line.startswith("VmHWM:"))
    cgroup = Path("/sys/fs/cgroup") / (proc / "cgroup").read_text().strip().split("::")[1].lstrip(
        "/"
    )
    total = int((cgroup / "memory.peak").read_text())
    stats = dict(line.split() for line in (cgroup / "cpu.stat").read_text().splitlines())
    wal = directory / "hub.db-wal"
    try:
        wal_bytes = wal.stat().st_size
    except FileNotFoundError:
        wal_bytes = 0
    row = dict(
        rss=rss,
        hwm=hwm,
        cgroup_memory=total,
        wal=wal_bytes,
        cpu_usec=int(stats["usage_usec"]),
        at=time.monotonic(),
        write_bytes=write_bytes(pid),
        backup_started=_backup_started(directory),
    )
    row.update(_clickhouse_probe(directory))
    return row


def percentile(samples, fraction):
    times = sorted(sample.elapsed for sample in samples if not sample.error)
    if not times or len(times) / len(samples) < fraction:
        return None
    return round(times[math.ceil(fraction * len(samples)) - 1], 6)


def tail_percentile(values, fraction):
    """The ``fraction`` tail of ``values``, or None when nothing was recorded.

    Callers pre-filter what they rank; an ``inf`` entry -- a batch that was never
    accepted -- simply ranks as the slowest and fails the gate on its own.
    """
    if not values:
        return None
    ordered = sorted(values)
    return round(ordered[math.ceil(fraction * len(ordered)) - 1], 6)


def batch_summary(samples, batch_times, fraction):
    """Per-attempt figures plus the gate's batch-level tail.

    Each batch is timed from its first send until it is accepted, retries included,
    so a resent 503 does not erase a compliant batch's figure nor hand a non-compliant
    run a None the gate cannot read. A batch never accepted carries ``inf`` internally;
    if the tail itself was unaccepted, report ``None`` and ``unaccepted_tail=True`` so
    the JSON report stays valid while still failing the gate.
    """
    tail = tail_percentile(batch_times, fraction)
    unaccepted = sum(not math.isfinite(value) for value in batch_times)
    unaccepted_tail = tail is not None and not math.isfinite(tail)
    return dict(
        series_summary(samples, fraction),
        percentile=None if unaccepted_tail else tail,
        unaccepted_tail=unaccepted_tail,
        unaccepted_batches=unaccepted,
    )


def _hybrid_totals(directory, profile, acknowledged, work, deleted):
    snap = hybrid_snapshot(directory)
    expected_calls = profile.calls + acknowledged + OLD_CALLS - deleted
    expected = (
        expected_calls,
        *(expected_calls * TOKENS[key] for key in ("fresh_in", "cache_read", "cache_write", "out")),
    )
    calls = tuple(snap[key] for key in ("calls", "fresh_in", "cache_read", "cache_write", "out"))
    return dict(
        calls=calls,
        acknowledged=acknowledged,
        positions=snap["positions"],
        jobs=snap["jobs"],
        reviews=snap["reviews"],
        late_calls=snap["late_calls"],
        expected_jobs=profile.jobs + work,
        exact=calls == expected
        and snap["positions"] == acknowledged
        and snap["jobs"] == snap["reviews"] == profile.jobs + work,
    )


def totals(directory, profile, acknowledged, work, deleted=0):
    if (directory / "hybrid.json").is_file():
        return _hybrid_totals(directory, profile, acknowledged, work, deleted)
    with closing(store.open_readonly(str(directory / "hub.db"))) as db:
        calls = db.execute(
            "SELECT count(*),sum(fresh_in),sum(cache_read),sum(cache_write),sum(out) FROM calls"
        ).fetchone()
        summed = db.execute(
            "SELECT sum(calls),sum(fresh_in),sum(cache_read),sum(cache_write),sum(out) "
            "FROM session_totals"
        ).fetchone()
        positions = db.execute(
            "SELECT coalesce(sum(delivered_through),0) FROM computers WHERE machine<>?",
            (SEED_MACHINE,),
        ).fetchone()[0]
        jobs = db.execute("SELECT count(*) FROM hub_jobs").fetchone()[0]
        reviews = db.execute("SELECT count(*) FROM hub_reviews").fetchone()[0]
        late = db.execute("SELECT calls FROM late_calls WHERE id=1").fetchone()
    # The seed's expired segment leaves through the daily closing; its figures stay in late_calls.
    expected_calls = profile.calls + acknowledged + OLD_CALLS - deleted
    expected = (
        expected_calls,
        *(expected_calls * TOKENS[key] for key in ("fresh_in", "cache_read", "cache_write", "out")),
    )
    return dict(
        calls=calls,
        acknowledged=acknowledged,
        positions=positions,
        jobs=jobs,
        reviews=reviews,
        late_calls=late[0] if late else 0,
        expected_jobs=profile.jobs + work,
        exact=calls == summed == expected
        and positions == acknowledged
        and jobs == reviews == profile.jobs + work,
    )


def monitor(directory, scratch, shared, process, pid, until, stop, samples):
    occupied, free = disk_sample(scratch, shared)
    peak_disk, min_free = occupied, free
    next_disk_sample = 0
    reason = None
    failures = []
    while time.monotonic() < until:
        try:
            free = free_space(scratch)
            min_free = min(min_free, free)
            if time.monotonic() >= next_disk_sample:
                occupied, free = disk_sample(scratch, shared)
                peak_disk = max(peak_disk, occupied)
                min_free = min(min_free, free)
                next_disk_sample = time.monotonic() + 1
            samples.append(resources(directory, pid))
            backup_status = directory / "backup.json"
            if backup_status.exists():
                try:
                    result = json.loads(backup_status.read_text())
                except json.JSONDecodeError:
                    result = {}
                if result.get("error") == "disk safety stop":
                    raise DiskStop(result["disk"], result["free"])
        except DiskStop as error:
            peak_disk = max(peak_disk, error.used or 0)
            min_free = min(min_free, error.free)
            reason = "disk safety stop"
            break
        except (OSError, ValueError, KeyError, StopIteration, subprocess.SubprocessError) as error:
            detail = f"{type(error).__name__}: {error}"
            if process.poll() is not None:
                reason = f"hub exited during load ({detail})"
                break
            # A single transient probe failure must not end the run; only repeated ones do.
            failures.append(detail)
            if len(failures) >= PROBE_RETRIES:
                reason = "resource monitor failed: " + "; ".join(failures)
                break
        else:
            failures.clear()
        stop.wait(0.2)
    if reason:
        stop.set()
        if process.poll() is None:
            process.terminate()
    return peak_disk, min_free, reason


def series_summary(samples, fraction):
    good = [sample.elapsed for sample in samples if not sample.error]
    return dict(
        attempts=len(samples),
        failures=dict(Counter(sample.error for sample in samples if sample.error)),
        percentile=percentile(samples, fraction),
        successful_percentile=round(sorted(good)[math.ceil(len(good) * fraction) - 1], 6)
        if good
        else None,
    )


def check_scores(profile, scores, acknowledged):
    rounds, remainder = divmod(min(profile.calls, profile.jobs * CALLS_PER_JOB), profile.jobs)
    start_calls = rounds * profile.selected + min(profile.selected, remainder)
    complete = [sample.result for sample in scores if not sample.error]
    for result in complete:
        rows = result["rows"]
        calls = sum(row["calls"] for row in rows)
        if (
            sum(row["jobs"] for row in rows) != profile.selected
            or not start_calls <= calls <= start_calls + acknowledged
            or result["ambiguous_calls"]
            or any(
                sum(row[field] or 0 for row in rows) != calls * TOKENS[field]
                for field in ("fresh_in", "cache_read", "cache_write", "out")
            )
        ):
            return False
    return bool(complete)


def mixed(directory, profile, settings, process, shared):
    http = ready(process, directory)
    url = f"https://127.0.0.1:{http['port']}"
    context = ssl.create_default_context(cafile=str(directory / "cert.pem"))
    first = resources(directory, http["pid"])
    samples = [first]
    stop = threading.Event()
    started = time.monotonic()
    until = started + profile.seconds
    scratch = directory.parent if shared else directory
    dispatcher = delivery_client.HTTPS(url, lambda: settings["dispatcher"], context=context)
    with concurrent.futures.ThreadPoolExecutor(max_workers=profile.senders + 2) as pool:
        writers = [
            pool.submit(
                usage,
                delivery_client.HTTPS(url, lambda token=item["token"]: token, context=context),
                {k: item[k] for k in wire.ENROLLMENT},
                profile,
                index,
                until,
                stop,
            )
            for index, item in enumerate(settings["senders"])
        ]
        work = pool.submit(
            paced,
            lambda n: dispatcher.request(
                "/v1/work",
                data=wire.encode({"records": work_pair(profile.jobs + n, False)}),
                expected=200,
            ),
            profile.pairs_per_minute and 60 / profile.pairs_per_minute,
            until,
            stop,
        )
        score = pool.submit(
            paced,
            lambda _: dispatcher.request(f"/v1/scorecard?from={START}&to={END}"),
            profile.score_interval,
            until,
            stop,
        )
        disk, free, reason = monitor(
            directory, scratch, shared, process, http["pid"], until, stop, samples
        )
        elapsed = min(profile.seconds, time.monotonic() - started)
        accepted = [writer.result() for writer in writers]
        work_results, score_results = work.result(), score.result()
    batches = [sample for results, _times, _offered, _count in accepted for sample in results]
    batch_times = [value for _results, times, _offered, _count in accepted for value in times]
    acknowledged = sum(count for _results, _times, _offered, count in accepted)
    offered = sum(count for _results, _times, count, _count in accepted)
    sizes = sender_batches(profile)
    timed_count = sum(
        size
        for size, (results, _times, _offered, _count) in zip(sizes, accepted)
        for sample in results
        if not sample.error and sample.completed <= until
    )
    pre_backup = [row for row in samples if not row["backup_started"]]
    before = pre_backup[-1] if pre_backup else first
    before_count = sum(
        size
        for size, (results, _times, _offered, _count) in zip(sizes, accepted)
        for sample in results
        if not sample.error and sample.completed <= before["at"]
    )
    before_bytes = before["write_bytes"] - first["write_bytes"]
    combined = [
        row["hwm"] + row["clickhouse_rss"]
        for row in samples
        if row.get("clickhouse_rss") is not None and row.get("hwm") is not None
    ]
    part_counts = [row["active_parts"] for row in samples if row.get("active_parts") is not None]
    part_errors = [row["parts_errors"] for row in samples if row.get("parts_errors") is not None]

    return dict(
        runtime=round(elapsed, 3),
        throughput=round(timed_count / elapsed, 3),
        batches=batch_summary(batches, batch_times, 0.99),
        scorecards=series_summary(score_results, 0.95),
        work=series_summary(work_results, 0.95),
        acknowledged=acknowledged,
        offered=offered,
        work_accepted=sum(not sample.error for sample in work_results),
        exact_scorecards=check_scores(profile, score_results, acknowledged),
        # run_gate checks combined RSS (hub VmHWM plus ClickHouse MemoryResident).
        # Sampled VmRSS can miss a spike, and the cgroup peak includes page cache,
        # which fills to MemoryMax. Both stay evidence only, as does the journal.
        rss=max(row["rss"] for row in samples),
        hwm=max(row["hwm"] for row in samples),
        memory=max(row["cgroup_memory"] for row in samples),
        wal=max(row["wal"] for row in samples),
        combined_rss=max(combined) if combined else None,
        active_parts=max(part_counts) if part_counts else None,
        parts_errors=sum(part_errors) if part_errors else None,
        disk=disk,
        free=free,
        cpu_usec=samples[-1]["cpu_usec"] - first["cpu_usec"],
        hub_write_bytes=samples[-1]["write_bytes"] - first["write_bytes"],
        pre_backup_write_bytes=before_bytes,
        pre_backup_calls=before_count,
        pre_backup_bytes_per_call=round(before_bytes / before_count, 2) if before_count else None,
        stop=reason,
        host_load_end=os.getloadavg(),
    )


def host_sample():
    available = next(
        int(line.split()[1]) * 1024
        for line in Path("/proc/meminfo").read_text().splitlines()
        if line.startswith("MemAvailable:")
    )
    return dict(load=os.getloadavg(), available_memory=available)


def shutdown(process):
    if process.poll() is None:
        process.terminate()
    try:
        # A finishing backup or closing pass may outlive SIGTERM; only then kill.
        process.wait(timeout=SHUTDOWN_WAIT)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def wait_for_other_tests(scratch):
    matcher = re.compile(r"scripts/(?:verify-full\.sh|quality\.py all|run-tests\.py)(?: |$)")
    while True:
        free_space(scratch)
        process_list = subprocess.run(
            ["ps", "-eo", "args="],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.splitlines()
        if not any(matcher.search(line) for line in process_list):
            return
        time.sleep(5)


def _start_hybrid(directory, seconds):
    log_path = directory / "hub-recovery.log"
    with log_path.open("ab") as log:
        return subprocess.Popen(
            scope_command(directory, seconds, True, False, hybrid=True, recover=True),
            stdout=log,
            stderr=log,
        )


def _kill_process(process):
    if process.poll() is not None:
        return
    process.send_signal(signal.SIGKILL)
    try:
        process.wait(timeout=30)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def _reopen_and_stop(directory):
    marker = directory / "ready.json"
    if marker.exists():
        marker.unlink()
    restarted = _start_hybrid(directory, 30)
    try:
        ready(restarted, directory)
    finally:
        shutdown(restarted)


def _recovery_cycle(directory, process, name):
    print(f"recovery {name}", file=sys.stderr, flush=True)
    victim = process if process.poll() is None else _start_hybrid(directory, 30)
    if victim is not process:
        try:
            ready(victim, directory)
        except Exception:
            shutdown(victim)
            raise
    _kill_process(victim)
    _reopen_and_stop(directory)


def _restore_hybrid_backup(directory, backup_path):
    if not backup_path:
        raise RuntimeError("hybrid backup path was not recorded")
    env = os.environ.copy()
    existing = env.get("PYTHONPATH")
    env["PYTHONPATH"] = f"{ROOT}{os.pathsep}{existing}" if existing else str(ROOT)
    command = [
        sys.executable,
        "-m",
        "erg.cli",
        "hub",
        "restore",
        str(backup_path),
        "--database",
        str(directory / "hub.db"),
        "--discard-newer",
        "--clickhouse-url",
        _hybrid_url(directory) or clickhouse_url(),
    ]
    completed = subprocess.run(command, capture_output=True, text=True, env=env)
    if completed.returncode:
        detail = (completed.stderr or completed.stdout or "restore failed").strip()
        raise RuntimeError(detail)


def measure_recovery(directory, process, *, cycle=None, restore=None, snapshot=None):
    """Kill and reopen for mid-batch and closing, then restore the mid-load backup.

    The backup check compares against the snapshot taken when that backup finished,
    not against the end of the load. The two kill checks compare against the end.
    """
    snapshot = snapshot or hybrid_snapshot
    cycle = cycle or (lambda proc, name: _recovery_cycle(directory, proc, name))
    restore = restore or (lambda path: _restore_hybrid_backup(directory, path))
    end = snapshot(directory)
    expected_backup = end
    bundle = None
    marker = directory / "backup.json"
    if marker.is_file():
        try:
            report = json.loads(marker.read_text())
        except (OSError, ValueError):
            report = {}
        if isinstance(report.get("snapshot"), dict):
            expected_backup = report["snapshot"]
        bundle = report.get("path")
    checks = {}
    for name in ("mid_batch", "closing"):
        cycle(process, name)
        checks[name] = {"expected": end, "actual": snapshot(directory)}
    restore(bundle)
    checks["backup_restore"] = {"expected": expected_backup, "actual": snapshot(directory)}
    return recovery_report(checks)


def run(scratch, profile, template, gate, hybrid=False):
    with tempfile.TemporaryDirectory(dir=scratch, prefix="run-") as temp:
        directory = Path(temp)
        subprocess.run(
            ["cp", "--reflink=always", str(template), str(directory / "hub.db")],
            check=True,
            capture_output=True,
        )
        if hybrid:
            (directory / "hybrid.json").write_text(json.dumps({"url": clickhouse_url()}))
        initial = disk_sample(scratch, True)
        settings = fixture(directory, profile)
        wait_for_other_tests(scratch)
        host = host_sample()
        with (directory / "hub.log").open("wb") as log:
            process = subprocess.Popen(
                scope_command(directory, profile.seconds, True, profile.backup, hybrid=hybrid),
                stdout=log,
                stderr=log,
            )
            try:
                result = mixed(directory, profile, settings, process, True)
                alive = process.poll() is None
                if gate and hybrid and alive and result.get("stop") is None:
                    try:
                        result["recovery"] = measure_recovery(directory, process)
                    except Exception as error:
                        result["stop"] = f"kill/restore recovery failed: {error}"
            finally:
                shutdown(process)
        result["host_start"] = host
        result["seed_disk"], result["seed_free"] = initial
        result["live_bytes"] = (directory / "hub.db").stat().st_size
        closing_status = directory / "closing.json"
        result["closing"] = (
            json.loads(closing_status.read_text()) if closing_status.exists() else None
        )
        backup_status = directory / "backup.json"
        result["backup"] = json.loads(backup_status.read_text()) if backup_status.exists() else None
        deleted = (result["closing"] or {}).get("deleted", 0)
        result["totals"] = totals(
            directory, profile, result["acknowledged"], result["work_accepted"], deleted
        )
        # Every release-gate check rides on this stop: the passes above and the run's
        # own totals, scorecard answers, accepted calls, latency, combined RSS,
        # disk writes, parts, and kill/restore recovery.
        if gate and result["stop"] is None:
            result["stop"] = gate_stop(result["closing"], result["backup"]) or run_gate(result)
        backup_path = (result["backup"] or {}).get("path")
        backup_db = Path(backup_path) if backup_path else directory / "backup.db"
        if backup_db.exists():
            result["backup_bytes"] = backup_db.stat().st_size
        result["hub_exit"] = process.returncode
        if process.returncode and not result["stop"]:
            result["stop"] = "hub exited"
        return result


def run_series(scratch, profiles, mode):
    free = free_space(scratch)
    if mode != "smoke" and free < profiles[0].free_at_start:
        print(json.dumps(dict(mode=mode, free=free, stop="too little free space")), flush=True)
        raise SystemExit(1)
    with tempfile.TemporaryDirectory(dir=scratch, prefix="erg-hub-load-") as temp:
        directory = Path(temp)
        command = [
            "ionice",
            "-c",
            "3",
            sys.executable,
            str(Path(__file__).resolve()),
            "--bulk-seed",
            str(directory),
        ]
        if mode == "adr":
            # Keep the directory last: tests treat the final argument as the seed path.
            # --hybrid must not sit between --bulk-seed and that path.
            command.insert(-2, "--hybrid")
        else:
            command.append("--" + mode)
        completed = subprocess.run(command, stdout=subprocess.PIPE, text=True)
        if completed.stdout:
            print(completed.stdout, end="", flush=True)
        if completed.returncode:
            if not completed.stdout.strip():
                print(
                    json.dumps(
                        dict(
                            stop="seed process exited without a result",
                            exit_status=completed.returncode,
                        )
                    ),
                    flush=True,
                )
            raise SystemExit(completed.returncode)
        template = directory / "template.db"
        (directory / "hub.db").rename(template)
        for index, profile in enumerate(profiles):
            print(f"starting run {index + 1}", file=sys.stderr, flush=True)
            result = run(directory, profile, template, mode == "adr", hybrid=(mode == "adr"))
            print(
                json.dumps(
                    dict(run=index + 1, mode=mode, rate=profile.rate, **result),
                    allow_nan=False,
                ),
                flush=True,
            )
            # Any failed check ends the series non-zero: a gate shortfall, an
            # interrupted or overrunning pass, a disk stop, or a dead hub.
            if result["stop"]:
                raise SystemExit(1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scratch", type=Path, default=ROOT.parent)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--smoke", action="store_true", help="quick end-to-end harness check")
    parser.add_argument(
        "--speed", action="store_true", help="2.7 million calls at a steady 10 and 50 calls/s"
    )
    parser.add_argument("--serve", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--bulk-seed", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--seconds", type=float, help=argparse.SUPPRESS)
    parser.add_argument("--shared", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--backup", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--hybrid", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--recover", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.serve:
        serve(
            args.serve,
            args.seconds,
            args.shared,
            args.backup,
            hybrid=args.hybrid,
            recover=args.recover,
        )
        return
    args.scratch = args.scratch.resolve()
    if any(path == args.scratch or path in args.scratch.parents for path in (ROOT, Path("/tmp"))):
        parser.error("scratch must be outside the checkout and /tmp")
    if args.runs < 1:
        parser.error("runs must be positive")
    mode = "smoke" if args.smoke else "speed" if args.speed else "adr"
    profiles = dict(
        smoke=[Workload(50000, 112, 28, 6, 8, 500, 50, 0.5, small_senders=0)] * args.runs,
        speed=SPEED_CHECK,
        adr=[Workload()] * args.runs,
    )[mode]
    try:
        if args.bulk_seed:
            print(
                json.dumps(
                    dict(mode="seed", **seed_bulk(args.bulk_seed, profiles[0], hybrid=args.hybrid))
                ),
                flush=True,
            )
            return
        run_series(args.scratch, profiles, mode)
    except DiskStop as error:
        print(
            json.dumps(dict(stop="disk safety stop", disk=error.used, free=error.free)), flush=True
        )
        raise SystemExit(1) from None
    except SeedStop as error:
        print(json.dumps(dict(stop=str(error))), flush=True)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
