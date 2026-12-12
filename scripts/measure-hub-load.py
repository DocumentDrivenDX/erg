#!/usr/bin/env python3
"""Run ADR-004 on a synthetic temporary ledger and real loopback HTTPS."""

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
import uuid
from collections import Counter
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from erg import (  # noqa: E402 - run against this checkout
    call_projection,
    delivery_client,
    hub_fields,
    hub_http,
    hub_store,
    store,
    unified,
)
from erg import delivery_protocol as wire  # noqa: E402 - run against this checkout

DAY = 86400
START = 1796083200
END = START + 30 * DAY
DISK_LIMIT = 48_000_000_000
START_FREE = 80_000_000_000
DISK_STOP = DISK_LIMIT - 1_000_000_000
FREE_FLOOR = 40_000_000_000
MEMORY_LIMIT = 512_000_000
SEED_WRITE_LIMIT = 100_000_000_000
SEED_TIME_LIMIT = 45 * 60
SEED_MACHINE = str(uuid.UUID(int=1, version=4))
SEED_ENROLLMENT = str(uuid.UUID(int=2, version=4))
TOKENS = dict(fresh_in=12, cache_read=3, cache_write=0, out=5, reasoning=0)
MODEL = "gpt-5.5"


@dataclass(frozen=True)
class Workload:
    calls: int = 9_000_000
    jobs: int = 20_000
    selected: int = 5_000
    seconds: int = 1800
    senders: int = 8
    batch: int = 500
    pairs_per_minute: int = 50
    score_interval: float = 5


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


def seed_calls(db, directory, profile, machine, inspect=None, checkpoints=(50_000, 500_000)):
    columns = [name for name, _ in call_projection.columns(db)]
    sample = call(1, 0)
    source = ("machine", *(name for name in columns if name in sample))
    insert = f"INSERT INTO llm({','.join(source)}) VALUES({','.join('?' for _ in source)})"
    winner_columns = ",".join("l." + call_projection.quoted(name) for name in columns)
    # These fixture IDs are distinct, so every inserted call is also its canonical winner.
    winner = f"INSERT INTO call_winner_rows SELECT {call_projection.key('l')},{winner_columns} FROM llm l WHERE rowid>?"
    clock = db.execute("SELECT seq FROM journal_clock").fetchone()[0]
    for start in range(0, profile.calls, 5000):
        disk_sample(directory)
        stop = min(start + 5000, profile.calls)
        events = [call(index + 1, index % profile.jobs) for index in range(start, stop)]
        normalized = [unified.normalize(machine, event) for event in events]
        with db:
            previous = db.execute("SELECT coalesce(max(rowid),0) FROM llm").fetchone()[0]
            db.executemany(insert, ((machine, *(event[k] for k in source[1:])) for event in events))
            db.execute(winner, (previous,))
            db.execute("DELETE FROM call_winner_dirty")
            db.executemany(
                "INSERT INTO observations VALUES(?,?,?,?,?,?,?)",
                ((*row, clock + start + offset) for offset, row in enumerate(normalized, 1)),
            )
            db.executemany(
                "INSERT INTO hub_revisions VALUES(?,1,?,?)",
                ((row[0], start + offset, row[5]) for offset, row in enumerate(normalized, 1)),
            )
            db.execute("UPDATE journal_clock SET seq=?", (clock + stop,))
        if inspect and stop in checkpoints:
            inspect(db, stop)
        if stop % 500_000 == 0:
            print(f"seeded {stop:,} calls", file=sys.stderr, flush=True)


def seed_work(db, directory, profile, machine):
    for start in range(0, profile.jobs, 250):
        disk_sample(directory)
        ids = range(start, min(start + 250, profile.jobs))
        lines = (
            json.dumps(
                dict(
                    t="session",
                    uid="codex:" + session(index),
                    ts=START,
                    tool="codex",
                    session=session(index),
                    kind="main",
                )
            )
            for index in ids
        )
        store.ingest(db, lines, machine=machine)
        hub_store.accept_work(db, [r for i in ids for r in work_pair(i, i < profile.selected)])


def seed(directory, profile, inspect=None, checkpoints=(50_000, 500_000)):
    machine = hub_fields.new_machine_id()
    os.environ["SQLITE_TMPDIR"] = str(directory)
    with closing(hub_store.connect(directory / "hub.db")) as db:
        # The seed is disposable. Restore WAL before the server opens the measured store.
        db.execute("PRAGMA journal_mode=OFF")
        db.execute("PRAGMA synchronous=OFF")
        db.execute("PRAGMA cache_size=-262144")
        seed_work(db, directory, profile, machine)
        if inspect:
            inspect(db, 0)
        seed_calls(db, directory, profile, machine, inspect, checkpoints)
        db.execute("PRAGMA journal_mode=WAL")
    return disk_sample(directory)


def storage_snapshot(db, calls):
    rows = db.execute(
        "SELECT d.name,coalesce(s.type,'table'),coalesce(s.tbl_name,d.name),"
        "sum(d.pgsize),sum(d.payload),sum(d.unused) FROM dbstat d "
        "LEFT JOIN sqlite_schema s ON s.name=d.name GROUP BY d.name,s.type,s.tbl_name"
    )
    page_size = db.execute("PRAGMA page_size").fetchone()[0]
    return dict(
        calls=calls,
        file_bytes=page_size * db.execute("PRAGMA page_count").fetchone()[0],
        freelist_bytes=page_size * db.execute("PRAGMA freelist_count").fetchone()[0],
        objects=[
            dict(
                name=name,
                kind=kind,
                owner=owner,
                page_bytes=pages,
                payload_bytes=payload,
                unused_bytes=unused,
            )
            for name, kind, owner, pages, payload, unused in rows
        ],
        call_payload_bytes=db.execute(
            "SELECT coalesce(sum(length(payload)),0) FROM observations WHERE kind='llm'"
        ).fetchone()[0],
    )


def inspect_seed(scratch):
    with tempfile.TemporaryDirectory(dir=scratch, prefix="erg-hub-load-audit-") as directory:
        seed(
            Path(directory),
            Workload(calls=500_000),
            lambda db, calls: print(json.dumps(storage_snapshot(db, calls)), flush=True),
        )


def write_bytes(pid="self"):
    fields = Path(f"/proc/{pid}/io").read_text().splitlines()
    return next(int(line.split()[1]) for line in fields if line.startswith("write_bytes:"))


def baseline_io(scratch):
    if free_space(scratch) < START_FREE:
        raise RuntimeError("requires 80 GB free before starting")
    started = time.monotonic()
    opening = write_bytes()

    def capture(db, calls):
        print(
            json.dumps(
                dict(
                    calls=calls,
                    write_bytes=write_bytes() - opening,
                    seconds=time.monotonic() - started,
                )
            ),
            flush=True,
        )

    with tempfile.TemporaryDirectory(dir=scratch, prefix="erg-hub-load-baseline-") as directory:
        seed(Path(directory), Workload(calls=2_000_000), capture, (500_000, 1_000_000, 2_000_000))


SEED_ENVELOPE = dict(
    enrollment_id=SEED_ENROLLMENT,
    installation_id=SEED_MACHINE,
    destination_generation="1",
)
BULK_BATCH = 50_000


class SeedStop(RuntimeError):
    pass


def seed_items(first, stop, profile):
    events = []
    normalized = []
    items = []
    for seq in range(first, stop):
        event = call(seq, (seq - 1) % profile.jobs)
        row = unified.normalize(SEED_MACHINE, event)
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
        items.append(wire.record_items(record, seq)[0])
        events.append(event)
        normalized.append((row, seq))
    return events, normalized, items


def seed_wire_batches(items):
    for start in range(0, len(items), wire.MAX_ITEMS):
        batch = items[start : start + wire.MAX_ITEMS]
        first = batch[0]["delivery_seq"]
        batch_id = opaque(60_000_000_000 + first)
        raw = wire.encode(
            dict(SEED_ENVELOPE, protocol_version=wire.VERSION, batch_id=batch_id, items=batch)
        )
        yield batch_id, raw, [item["delivery_seq"] for item in batch]


def seed_receipts(items):
    for batch_id, raw, sequences in seed_wire_batches(items):
        through = sequences[-1]
        digest = wire.digest(raw)
        receipt = dict(
            protocol_version=wire.VERSION,
            batch_id=batch_id,
            batch_sha256=digest,
            enrollment_id=SEED_ENROLLMENT,
            destination_generation="1",
            state="accepted",
            accepted_delivery_seqs=sequences,
            materialized_through=through,
            projected_through=through,
        )
        yield SEED_MACHINE, 1, batch_id, digest, json.dumps(receipt)


def defer_indexes(db):
    indexes = db.execute(
        "SELECT name,sql FROM sqlite_schema WHERE type='index' AND sql IS NOT NULL "
        "AND tbl_name IN ('llm','observations','call_winner_rows','hub_revisions','hub_receipts') "
        "ORDER BY name"
    ).fetchall()
    triggers = db.execute(
        "SELECT name,sql FROM sqlite_schema WHERE type='trigger' AND name IN (?,?,?)",
        call_projection.TRIGGERS,
    ).fetchall()
    with db:
        for name, _ in indexes:
            db.execute("DROP INDEX " + call_projection.quoted(name))
        for name, _ in triggers:
            db.execute("DROP TRIGGER " + call_projection.quoted(name))
    return [sql for _, sql in indexes + triggers]


def bulk_calls(db, directory, profile, budget):
    columns = [name for name, _ in call_projection.columns(db)]
    header = ("machine", *store.COLS["llm"])
    insert = f"INSERT INTO llm({','.join(header)}) VALUES({','.join('?' for _ in header)})"
    fields = ",".join("l." + call_projection.quoted(key) for key in columns)
    winner = f"INSERT INTO call_winner_rows SELECT {call_projection.key('l')},{fields} FROM llm l WHERE rowid>?"
    clock = db.execute("SELECT seq FROM journal_clock").fetchone()[0]
    for first in range(1, profile.calls + 1, BULK_BATCH):
        budget()
        stop = min(first + BULK_BATCH, profile.calls + 1)
        events, normalized, items = seed_items(first, stop, profile)
        normalized.sort(key=lambda entry: entry[0][0])
        with db:
            previous = db.execute("SELECT coalesce(max(rowid),0) FROM llm").fetchone()[0]
            db.executemany(
                insert, ((SEED_MACHINE, *(event.get(k) for k in header[1:])) for event in events)
            )
            db.execute(winner, (previous,))
            db.executemany(
                "INSERT INTO observations VALUES(?,?,?,?,?,?,?)",
                ((*row, clock + seq) for row, seq in normalized),
            )
            db.executemany(
                "INSERT INTO hub_revisions VALUES(?,1,?,?)",
                ((row[0], seq, row[5]) for row, seq in normalized),
            )
            db.executemany("INSERT INTO hub_receipts VALUES(?,?,?,?,?)", seed_receipts(items))
            db.execute("UPDATE journal_clock SET seq=?", (clock + stop - 1,))
        if (stop - 1) % 500_000 == 0:
            print(f"bulk seeded {stop - 1:,} calls", file=sys.stderr, flush=True)
    with db:
        db.execute("INSERT INTO hub_positions VALUES(?,1,?)", (SEED_MACHINE, profile.calls))


def seed_bulk(directory, profile):
    opening = write_bytes()
    started = time.monotonic()
    deferred_error = None
    last_check = 0
    measured = profile.calls >= 1_000_000
    time_limit = SEED_TIME_LIMIT * profile.calls / Workload.calls
    write_limit = SEED_WRITE_LIMIT * profile.calls / Workload.calls

    def budget():
        now = time.monotonic()
        used, free = disk_sample(directory)
        written = write_bytes() - opening
        if measured and (now - started > time_limit or written > write_limit):
            raise SeedStop(
                f"seed budget stop after {now - started:.1f} seconds and {written} write bytes"
            )
        return used, free

    def progress():
        nonlocal deferred_error, last_check
        now = time.monotonic()
        if now - last_check >= 0.2:
            last_check = now
            try:
                budget()
            except (DiskStop, SeedStop) as error:
                deferred_error = error
                return 1
        return 0

    os.environ["SQLITE_TMPDIR"] = str(directory)
    path = directory / "hub.db"
    with closing(hub_store.connect(path)) as db:
        db.execute("PRAGMA journal_mode=OFF")
        db.execute("PRAGMA synchronous=OFF")
        db.execute("PRAGMA cache_size=-3145728")
        seed_work(db, directory, profile, SEED_MACHINE)
        schema = defer_indexes(db)
        bulk_calls(db, directory, profile, budget)
        db.set_progress_handler(progress, 100_000)
        try:
            for statement in schema:
                budget()
                db.execute(statement)
        except sqlite3.OperationalError:
            if deferred_error:
                raise deferred_error from None
            raise
        finally:
            db.set_progress_handler(None, 0)
        db.execute("PRAGMA journal_mode=WAL")
    with path.open("rb") as ledger:
        os.fsync(ledger.fileno())
    size, free = budget()
    return dict(
        calls=profile.calls,
        jobs=profile.jobs,
        allocated=size,
        free=free,
        seconds=round(time.monotonic() - started, 3),
        write_bytes=write_bytes() - opening,
    )


def seed_reference(directory, profile):
    os.environ["SQLITE_TMPDIR"] = str(directory)
    with closing(hub_store.connect(directory / "hub.db")) as db:
        seed_work(db, directory, profile, SEED_MACHINE)
        for first in range(1, profile.calls + 1, wire.MAX_ITEMS):
            disk_sample(directory)
            stop = min(first + wire.MAX_ITEMS, profile.calls + 1)
            _, _, items = seed_items(first, stop, profile)
            for _, raw, _ in seed_wire_batches(items):
                hub_store.accept_batch(
                    db,
                    raw,
                    wire.digest(raw),
                    enrollment=SEED_ENROLLMENT,
                    machine=SEED_MACHINE,
                    generation=1,
                )


def compare_seed(bulk, reference):
    with closing(store.open_readonly(str(bulk))) as db:
        db.execute("ATTACH DATABASE ? AS reference", (reference.as_uri() + "?mode=ro",))
        sql = "SELECT type,name,tbl_name,sql FROM {}.sqlite_schema ORDER BY type,name"
        if (
            db.execute(sql.format("main")).fetchall()
            != db.execute(sql.format("reference")).fetchall()
        ):
            raise RuntimeError("bulk and hub schemas differ")
        tables = db.execute(
            "SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name"
        ).fetchall()
        for (table,) in tables:
            name = call_projection.quoted(table)
            if table == "machines":
                fields = "machine,os,ncpu,last_perf"  # last_sync records wall-clock ingest time.
            else:
                fields = "*"
            for left, right in (("main", "reference"), ("reference", "main")):
                unequal = db.execute(
                    f"SELECT {fields} FROM {left}.{name} EXCEPT SELECT {fields} FROM {right}.{name} LIMIT 1"
                ).fetchone()
                if unequal:
                    raise RuntimeError(f"bulk and hub rows differ in {table}")
        return {
            table: db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            for table in (
                "llm",
                "observations",
                "call_winner_rows",
                "hub_revisions",
                "hub_receipts",
                "hub_positions",
                "hub_jobs",
                "hub_reviews",
            )
        }


def bulk_probe(scratch):
    if free_space(scratch) < START_FREE:
        raise RuntimeError("requires 80 GB free before starting")
    with tempfile.TemporaryDirectory(dir=scratch, prefix="erg-hub-load-compare-") as temp:
        directory = Path(temp)
        bulk, reference = directory / "bulk", directory / "reference"
        bulk.mkdir()
        reference.mkdir()
        comparison = Workload(calls=50_000, jobs=112, selected=28)
        seed_bulk(bulk, comparison)
        seed_reference(reference, comparison)
        exact = compare_seed(bulk / "hub.db", reference / "hub.db")
        print(json.dumps(dict(mode="compare", exact=exact)), flush=True)
    with tempfile.TemporaryDirectory(dir=scratch, prefix="erg-hub-load-probe-") as temp:
        result = seed_bulk(Path(temp), Workload(calls=1_000_000))
        print(
            json.dumps(
                dict(
                    mode="probe",
                    projected_seed_seconds=result["seconds"] * 9,
                    projected_seed_write_bytes=result["write_bytes"] * 9,
                    **result,
                )
            ),
            flush=True,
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
    (directory / "rates.json").write_text(
        json.dumps(
            dict(
                entries=[
                    dict(
                        model=MODEL,
                        as_of="2026-01-01",
                        source="fixture",
                        input=1,
                        cache_read=1,
                        output=1,
                    )
                ]
            )
        )
    )
    return settings


def backup(directory, finished, stop, scratch, shared):
    try:
        with closing(store.open_readonly(str(directory / "hub.db"))) as source, closing(
            sqlite3.connect(directory / "backup.db")
        ) as target:
            next_check = 0
            next_time = 0

            def progress(status, remaining, total):
                nonlocal next_check, next_time
                if stop.is_set():
                    raise RuntimeError("backup interrupted")
                free_space(scratch)
                copied_pages = total - remaining
                now = time.monotonic()
                if copied_pages >= next_check or now >= next_time or not remaining:
                    disk_sample(scratch, shared)
                    next_check = copied_pages + 8192
                    next_time = now + 0.5

            source.backup(target, pages=256, progress=progress, sleep=0.01)
            ok = target.execute("PRAGMA quick_check").fetchall() == [("ok",)]
        finished.write_text(json.dumps({"ok": ok}))
    except DiskStop as error:
        finished.write_text(
            json.dumps(
                {"ok": False, "error": "disk safety stop", "disk": error.used, "free": error.free}
            )
        )
        stop.set()
    except (OSError, ValueError, RuntimeError, sqlite3.Error, subprocess.SubprocessError) as error:
        finished.write_text(json.dumps({"ok": False, "error": type(error).__name__}))


def serve(directory, seconds, shared):
    scratch = directory.parent if shared else directory
    settings = json.loads((directory / "fixture.json").read_text())
    os.environ["SQLITE_TMPDIR"] = str(directory)
    os.environ["ERG_PRICE_LEDGER"] = str(directory / "rates.json")
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(directory / "cert.pem", directory / "key.pem")
    grants = {
        item["token"]: hub_http.Grant("send", item["enrollment_id"], item["installation_id"], 1)
        for item in settings["senders"]
    }
    grants[settings["dispatcher"]] = hub_http.Grant("dispatcher")
    stop = threading.Event()
    with hub_http.Server(("127.0.0.1", 0), directory / "hub.db", context, grants) as http:

        def stop_server(*_):
            stop.set()
            threading.Thread(target=http.shutdown).start()

        signal.signal(signal.SIGTERM, stop_server)
        start_backup = threading.Timer(
            seconds / 2, backup, args=(directory, directory / "backup.json", stop, scratch, shared)
        )
        start_backup.start()
        (directory / "ready.json").write_text(
            json.dumps({"port": http.server_port, "pid": os.getpid()})
        )
        try:
            http.serve_forever(poll_interval=0.05)
        finally:
            stop.set()
            start_backup.cancel()
            start_backup.join()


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
    first = 1
    while time.monotonic() < deadline and not stop.is_set():
        items = []
        for offset in range(profile.batch):
            seq = first + offset
            number = profile.calls + 1 + (seq - 1) * profile.senders + sender_number
            event = call(number, (number - 1) % profile.selected)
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
        while time.monotonic() < deadline and not stop.is_set():
            sample = request(
                lambda: client.submit(raw, digest, sent_at=int(time.time()), version="load")
            )
            samples.append(sample)
            if sample.result is not None:
                sequences = list(range(first, first + profile.batch))
                if (
                    sample.result.get("batch_sha256") != digest
                    or sample.result.get("accepted_delivery_seqs") != sequences
                ):
                    raise RuntimeError("invalid batch receipt")
                first += profile.batch
                break
            stop.wait(0.05)
    return samples, first - 1


def paced(action, interval, until, stop):
    samples = []
    start = time.monotonic()
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        index = 0
        while start + index * interval < until:
            if stop.wait(max(0, start + index * interval - time.monotonic())):
                break
            samples.append(pool.submit(request, lambda n=index: action(n)))
            index += 1
        return [future.result() for future in samples]


def scope_command(directory, seconds, shared):
    return [
        "systemd-run",
        "--user",
        "--scope",
        "--quiet",
        "-p",
        "CPUQuota=50%",
        "-p",
        f"MemoryMax={MEMORY_LIMIT}",
        "-p",
        "MemorySwapMax=0",
        sys.executable,
        str(Path(__file__).resolve()),
        "--serve",
        str(directory),
        "--seconds",
        str(seconds),
        *(("--shared",) if shared else ()),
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


def resources(directory, pid):
    proc = Path("/proc") / str(pid)
    status = (proc / "status").read_text().splitlines()
    rss = next(int(line.split()[1]) * 1024 for line in status if line.startswith("VmRSS:"))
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
    return dict(
        rss=rss,
        cgroup_memory=total,
        wal=wal_bytes,
        cpu_usec=int(stats["usage_usec"]),
        at=time.monotonic(),
        write_bytes=write_bytes(pid),
        backup_started=(directory / "backup.db").exists(),
    )


def percentile(samples, fraction):
    times = sorted(sample.elapsed for sample in samples if not sample.error)
    if not times or len(times) / len(samples) < fraction:
        return None
    return round(times[math.ceil(fraction * len(samples)) - 1], 6)


def totals(directory, profile, acknowledged, work):
    with closing(store.open_readonly(str(directory / "hub.db"))) as db:
        calls = db.execute(
            "SELECT count(*),sum(fresh_in),sum(cache_read),sum(cache_write),sum(out) FROM llm"
        ).fetchone()
        positions = db.execute(
            "SELECT coalesce(sum(delivered_through),0) FROM hub_positions WHERE machine<>?",
            (SEED_MACHINE,),
        ).fetchone()[0]
        jobs = db.execute("SELECT count(*) FROM hub_jobs").fetchone()[0]
        reviews = db.execute("SELECT count(*) FROM hub_reviews").fetchone()[0]
        dirty = db.execute("SELECT count(*) FROM call_winner_dirty").fetchone()[0]
    expected_calls = profile.calls + acknowledged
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
        expected_jobs=profile.jobs + work,
        dirty=dirty,
        exact=calls == expected
        and positions == acknowledged
        and jobs == reviews == profile.jobs + work
        and dirty == 0,
    )


def monitor(directory, scratch, shared, process, pid, until, stop, samples):
    occupied, free = disk_sample(scratch, shared)
    peak_disk, min_free = occupied, free
    next_disk_sample = 0
    reason = None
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
        except (OSError, StopIteration, subprocess.SubprocessError):
            reason = (
                "hub exited during load"
                if process.poll() is not None
                else "resource monitor failed"
            )
            break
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
    rounds, remainder = divmod(profile.calls, profile.jobs)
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
            60 / profile.pairs_per_minute,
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
    batches = [sample for results, _ in accepted for sample in results]
    acknowledged = sum(n for _, n in accepted)
    timed_count = profile.batch * sum(
        not sample.error and sample.completed <= until for sample in batches
    )
    pre_backup = [row for row in samples if not row["backup_started"]]
    before = pre_backup[-1] if pre_backup else first
    before_count = profile.batch * sum(
        not sample.error and sample.completed <= before["at"] for sample in batches
    )
    before_bytes = before["write_bytes"] - first["write_bytes"]

    return dict(
        runtime=round(elapsed, 3),
        throughput=round(timed_count / elapsed, 3),
        batches=series_summary(batches, 0.99),
        scorecards=series_summary(score_results, 0.95),
        work=series_summary(work_results, 0.95),
        acknowledged=acknowledged,
        work_accepted=sum(not sample.error for sample in work_results),
        exact_scorecards=check_scores(profile, score_results, acknowledged),
        rss=max(row["rss"] for row in samples),
        memory=max(row["cgroup_memory"] for row in samples),
        wal=max(row["wal"] for row in samples),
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
        process.wait(timeout=10)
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


def run(scratch, profile, template):
    with tempfile.TemporaryDirectory(dir=scratch, prefix="run-") as temp:
        directory = Path(temp)
        subprocess.run(
            ["cp", "--reflink=always", str(template), str(directory / "hub.db")],
            check=True,
            capture_output=True,
        )
        initial = disk_sample(scratch, True)
        settings = fixture(directory, profile)
        wait_for_other_tests(scratch)
        host = host_sample()
        with (directory / "hub.log").open("wb") as log:
            process = subprocess.Popen(
                scope_command(directory, profile.seconds, True), stdout=log, stderr=log
            )
            try:
                result = mixed(directory, profile, settings, process, True)
            finally:
                shutdown(process)
        result["host_start"] = host
        result["seed_disk"], result["seed_free"] = initial
        result["live_bytes"] = (directory / "hub.db").stat().st_size
        result["totals"] = totals(
            directory, profile, result["acknowledged"], result["work_accepted"]
        )
        backup_status = directory / "backup.json"
        result["backup"] = json.loads(backup_status.read_text()) if backup_status.exists() else None
        backup_db = directory / "backup.db"
        if backup_db.exists():
            result["backup_bytes"] = backup_db.stat().st_size
        result["hub_exit"] = process.returncode
        if process.returncode and not result["stop"]:
            result["stop"] = "hub exited"
        return result


def run_series(scratch, profile, runs, smoke):
    free = free_space(scratch)
    if not smoke and free < START_FREE:
        print(
            json.dumps(dict(mode="adr", free=free, stop="requires 80 GB free before starting")),
            flush=True,
        )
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
        if smoke:
            command.append("--smoke")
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
        for index in range(runs):
            print(f"starting run {index + 1}", file=sys.stderr, flush=True)
            result = run(directory, profile, template)
            print(
                json.dumps(dict(run=index + 1, mode="smoke" if smoke else "adr", **result)),
                flush=True,
            )
            if result["stop"] in ("disk safety stop", "resource monitor failed"):
                raise SystemExit(1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scratch", type=Path, default=ROOT.parent)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument(
        "--inspect-seed",
        action="store_true",
        help="report storage at 50,000 and 500,000 seeded calls",
    )
    parser.add_argument(
        "--baseline-io", action="store_true", help="measure the original incremental seed writes"
    )
    parser.add_argument("--smoke", action="store_true", help="quick end-to-end harness check")
    parser.add_argument("--serve", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--bulk-seed", type=Path, help=argparse.SUPPRESS)
    parser.add_argument(
        "--bulk-probe", action="store_true", help="validate and measure the bulk seed"
    )
    parser.add_argument("--seconds", type=float, help=argparse.SUPPRESS)
    parser.add_argument("--shared", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.serve:
        serve(args.serve, args.seconds, args.shared)
        return
    args.scratch = args.scratch.resolve()
    if any(path == args.scratch or path in args.scratch.parents for path in (ROOT, Path("/tmp"))):
        parser.error("scratch must be outside the checkout and /tmp")
    if args.bulk_probe:
        try:
            bulk_probe(args.scratch)
        except (DiskStop, SeedStop) as error:
            print(json.dumps(dict(stop=str(error))), flush=True)
            raise SystemExit(1) from None
        return
    if args.baseline_io:
        baseline_io(args.scratch)
        return
    if args.inspect_seed:
        inspect_seed(args.scratch)
        return
    if args.runs < 1:
        parser.error("runs must be positive")
    profile = Workload(50000, 112, 28, 6, 8, 500, 50, 0.5) if args.smoke else Workload()
    try:
        if args.bulk_seed:
            print(json.dumps(dict(mode="seed", **seed_bulk(args.bulk_seed, profile))), flush=True)
            return
        run_series(args.scratch, profile, args.runs, args.smoke)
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
