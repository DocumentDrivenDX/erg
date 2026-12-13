"""Online backup, safe restore, and closing toggle for the self-hosted hub store.

This module manages hub.db only. access.db (resync marking and token revocations)
is not built yet; restore exposes a ``before_swap`` hook where access.db will run
before hub.db is replaced.
"""

import os
import re
import shutil
import sqlite3
import time
import uuid
from contextlib import closing
from pathlib import Path

from . import hub_store

KEEP_BACKUPS = 7
MIN_FREE_BYTES = hub_store.MIN_FREE_BYTES
BACKUP_PAGES = 256
BACKUP_SLEEP = 0.01
BACKUP_NAME = re.compile(r"^hub-[0-9]{8}T[0-9]{6}Z(?:-[0-9]+)?\.db$")
REQUIRED_TABLES = frozenset(
    {
        "models",
        "sessions",
        "session_copies",
        "calls",
        "session_totals",
        "review_prices",
        "review_models",
        "closed_calls",
        "closed_jobs",
        "closed_ambiguous",
        "late_calls",
        "computers",
        "receipts",
        "hub_jobs",
        "hub_reviews",
    }
)
ALLOWED_TABLES = REQUIRED_TABLES | frozenset({"hub_job_sessions", "hub_closing", "sqlite_sequence"})
_CORRUPT_CODES = frozenset({11, 24, 26})  # SQLITE_CORRUPT, SQLITE_FORMAT, SQLITE_NOTADB
_BUSY_CODES = frozenset({5, 6})  # SQLITE_BUSY, SQLITE_LOCKED


class HubServiceError(RuntimeError):
    """Safe, operator-facing error from hub backup/restore operations."""


class BackupSkippedError(HubServiceError):
    """Backup was skipped because free disk space is below ledger size plus 5 GB."""


class RestoreRefusedError(HubServiceError):
    """Restore was refused to protect newer, active, or unverifiable live data."""


def _error_code(error):
    return getattr(error, "sqlite_errorcode", 0) & 255


def _is_busy_error(error):
    text = str(error).lower()
    return _error_code(error) in _BUSY_CODES or "locked" in text or "busy" in text


def _is_corrupt_error(error):
    text = str(error).lower()
    return (
        _error_code(error) in _CORRUPT_CODES
        or "not a database" in text
        or "malformed" in text
        or "corrupt" in text
    )


def _timestamp_label(now=None):
    seconds = time.time() if now is None else now
    return time.strftime("%Y%m%dT%H%M%SZ", time.gmtime(seconds))


def _unique_path(directory, stem, suffix):
    candidate = directory / f"{stem}{suffix}"
    if not candidate.exists():
        return candidate
    for index in range(1, 10_000):
        candidate = directory / f"{stem}-{index:02d}{suffix}"
        if not candidate.exists():
            return candidate
    raise HubServiceError("could not allocate a unique filename")


def _ensure_private_dir(path):
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(path, 0o700)


def _create_private_file(path):
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
    os.close(fd)


def _fsync_file(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _fsync_dir(path):
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _open_readonly(path, *, timeout=30.0):
    db = sqlite3.connect(
        Path(path).resolve().as_uri() + "?mode=ro",
        uri=True,
        timeout=timeout,
    )
    try:
        db.execute("PRAGMA query_only=ON")
    except BaseException:
        db.close()
        raise
    return db


def _validate_open_hub_db(db):
    checks = db.execute("PRAGMA integrity_check").fetchall()
    if checks != [("ok",)]:
        raise HubServiceError("hub database failed integrity check")
    layout = db.execute("PRAGMA user_version").fetchone()[0]
    if layout != hub_store.LAYOUT:
        raise HubServiceError("file is not a supported hub database version")
    tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if not (REQUIRED_TABLES <= tables <= ALLOWED_TABLES):
        raise HubServiceError("file does not hold hub store tables")


def _verify_hub_db(path):
    target = Path(path)
    if not target.is_file():
        raise HubServiceError("hub database file does not exist")
    if target.stat().st_size == 0:
        raise HubServiceError("hub database file is empty")
    try:
        with closing(_open_readonly(target)) as db:
            _validate_open_hub_db(db)
    except HubServiceError:
        raise
    except sqlite3.Error as error:
        if _is_busy_error(error):
            raise HubServiceError("hub database is busy") from None
        raise HubServiceError("hub database is invalid or corrupt") from None


def _online_copy(src_path, dst_path):
    """Copy a SQLite database online into a standalone 0600 file and verify it."""
    _create_private_file(dst_path)
    try:
        with closing(_open_readonly(src_path)) as src, closing(
            sqlite3.connect(str(dst_path), timeout=30)
        ) as dst:
            src.backup(dst, pages=BACKUP_PAGES, sleep=BACKUP_SLEEP)
            dst.execute("PRAGMA journal_mode=DELETE")
            _validate_open_hub_db(dst)
        os.chmod(dst_path, 0o600)
        _fsync_file(dst_path)
    except BaseException:
        _unlink_quiet(dst_path)
        _unlink_quiet(Path(str(dst_path) + "-wal"))
        _unlink_quiet(Path(str(dst_path) + "-shm"))
        raise


def _unlink_quiet(path):
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass


def _ledger_size(database):
    total = database.stat().st_size
    wal = Path(str(database) + "-wal")
    if wal.is_file():
        total += wal.stat().st_size
    return total


def _backup_files(backup_dir):
    files = [
        entry
        for entry in backup_dir.iterdir()
        if entry.is_file() and BACKUP_NAME.fullmatch(entry.name)
    ]
    return sorted(files, key=lambda entry: entry.name)


def backup(
    database,
    backup_dir=None,
    *,
    keep=KEEP_BACKUPS,
    min_free_bytes=MIN_FREE_BYTES,
    now=None,
):
    """Create a checked online copy of hub.db, keep the newest backups, and return details."""
    if keep < 1:
        raise ValueError("keep must be at least 1")
    source = Path(database).resolve()
    if not source.is_file():
        raise HubServiceError("hub database file does not exist")
    destination = (
        Path(backup_dir).resolve() if backup_dir is not None else source.parent / "backups"
    )
    _ensure_private_dir(destination)

    needed = _ledger_size(source) + min_free_bytes
    free = shutil.disk_usage(destination).free
    if free < needed:
        raise BackupSkippedError(
            f"backup skipped: {free} bytes free, need at least {needed} bytes "
            f"(ledger size plus {min_free_bytes} bytes free)"
        )

    tmp_path = destination / f".hub-backup-{uuid.uuid4().hex}.tmp"
    try:
        _online_copy(source, tmp_path)
        final_path = _unique_path(destination, f"hub-{_timestamp_label(now)}", ".db")
        os.replace(tmp_path, final_path)
        _fsync_dir(destination)
    except BaseException:
        _unlink_quiet(tmp_path)
        raise

    existing = _backup_files(destination)
    pruned = []
    if len(existing) > keep:
        for old in existing[:-keep]:
            old.unlink()
            pruned.append(str(old))
        _fsync_dir(destination)
    kept = [str(entry) for entry in _backup_files(destination)]
    return dict(
        path=str(final_path),
        backup_dir=str(destination),
        kept=kept,
        pruned=pruned,
    )


def _check_not_in_use(database):
    """Refuse restore if another process holds hub.db open (e.g. a running hub server)."""
    try:
        conn = sqlite3.connect(str(database), timeout=0.1)
    except sqlite3.Error as error:
        if _is_busy_error(error):
            raise RestoreRefusedError(
                "hub database is in use; stop the hub server before restoring"
            ) from None
        if _is_corrupt_error(error):
            return
        raise RestoreRefusedError("could not open live hub database for restore check") from None
    try:
        conn.execute("PRAGMA locking_mode=EXCLUSIVE")
        conn.execute("BEGIN EXCLUSIVE")
        conn.rollback()
    except sqlite3.Error as error:
        if _is_busy_error(error):
            raise RestoreRefusedError(
                "hub database is in use; stop the hub server before restoring"
            ) from None
        if _is_corrupt_error(error):
            return
        raise RestoreRefusedError("could not verify live hub database is idle") from None
    finally:
        conn.close()


def _inspect_live_state(live_path):
    """Classify live hub.db as missing, corrupt, or healthy; fail closed if unverifiable."""
    if not live_path.exists():
        return "missing"
    if not live_path.is_file():
        raise RestoreRefusedError("live hub database path is not a regular file")
    if live_path.stat().st_size == 0:
        return "corrupt"
    try:
        with closing(_open_readonly(live_path, timeout=0.2)) as db:
            checks = db.execute("PRAGMA integrity_check").fetchall()
            if checks != [("ok",)]:
                return "corrupt"
            layout = db.execute("PRAGMA user_version").fetchone()[0]
            tables = {
                row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")
            }
            if layout != hub_store.LAYOUT or not (REQUIRED_TABLES <= tables <= ALLOWED_TABLES):
                raise RestoreRefusedError(
                    "live file is a healthy non-hub database; refusing to overwrite it"
                )
    except RestoreRefusedError:
        raise
    except sqlite3.Error as error:
        if _is_corrupt_error(error):
            return "corrupt"
        raise RestoreRefusedError("could not inspect live hub database; refusing restore") from None
    except OSError:
        raise RestoreRefusedError("could not read live hub database; refusing restore") from None
    _check_not_in_use(live_path)
    return "healthy"


def _has_table(db, schema, table):
    return (
        db.execute(
            f"SELECT 1 FROM {schema}.sqlite_master WHERE type='table' AND name=?", (table,)
        ).fetchone()
        is not None
    )


def _live_has_newer_data(live_path, backup_path):
    """True if healthy live hub.db has received data or closings not present in backup_path."""
    queries = (
        (
            "SELECT 1 FROM main.computers l LEFT JOIN bak.computers b ON b.machine=l.machine "
            "WHERE b.machine IS NULL OR l.generation>b.generation "
            "OR (l.generation=b.generation AND l.delivered_through>b.delivered_through) LIMIT 1"
        ),
        (
            "SELECT 1 FROM main.receipts l JOIN main.computers lc ON lc.id=l.computer "
            "LEFT JOIN bak.computers bc ON bc.machine=lc.machine "
            "LEFT JOIN bak.receipts b ON b.computer=bc.id AND b.generation=l.generation "
            "AND b.batch_id=l.batch_id "
            "WHERE b.batch_id IS NULL OR b.digest!=l.digest "
            "OR b.first!=l.first OR b.last!=l.last LIMIT 1"
        ),
        (
            "SELECT 1 FROM main.hub_jobs l LEFT JOIN bak.hub_jobs b ON b.job_id=l.job_id "
            "WHERE b.job_id IS NULL OR l.revision>b.revision "
            "OR (l.revision=b.revision AND l.record!=b.record) LIMIT 1"
        ),
        (
            "SELECT 1 FROM main.hub_reviews l "
            "LEFT JOIN bak.hub_reviews b ON b.job_id=l.job_id AND b.round=l.round "
            "WHERE b.job_id IS NULL OR l.revision>b.revision "
            "OR (l.revision=b.revision AND l.record!=b.record) LIMIT 1"
        ),
        (
            "SELECT 1 FROM main.calls l JOIN main.computers lc ON lc.id=l.computer "
            "LEFT JOIN bak.computers bc ON bc.machine=lc.machine "
            "LEFT JOIN bak.calls b ON b.key=l.key AND b.computer=bc.id "
            "WHERE (b.key IS NULL AND NOT EXISTS ("
            " SELECT 1 FROM bak.closed_calls cc WHERE cc.key=l.key"
            ")) "
            "OR l.generation>b.generation "
            "OR (l.generation=b.generation AND l.revision>b.revision) "
            "OR (l.generation=b.generation AND l.revision=b.revision "
            "    AND l.content_hash!=b.content_hash) LIMIT 1"
        ),
        (
            "SELECT 1 FROM main.session_copies l "
            "JOIN main.sessions ls ON ls.id=l.session "
            "JOIN main.computers lc ON lc.id=l.computer "
            "LEFT JOIN bak.sessions bs ON bs.tool=ls.tool AND bs.session=ls.session "
            "LEFT JOIN bak.computers bc ON bc.machine=lc.machine "
            "LEFT JOIN bak.session_copies b ON b.session=bs.id AND b.computer=bc.id "
            "WHERE b.session IS NULL OR l.generation>b.generation "
            "OR (l.generation=b.generation AND l.revision>b.revision) "
            "OR (l.generation=b.generation AND l.revision=b.revision "
            "    AND l.content_hash!=b.content_hash) LIMIT 1"
        ),
        (
            "SELECT 1 FROM main.closed_jobs l LEFT JOIN bak.closed_jobs b ON b.job_id=l.job_id "
            "WHERE b.job_id IS NULL LIMIT 1"
        ),
        (
            "SELECT 1 FROM main.closed_calls l LEFT JOIN bak.closed_calls b ON b.key=l.key "
            "WHERE b.key IS NULL LIMIT 1"
        ),
        (
            "SELECT 1 FROM main.closed_ambiguous l LEFT JOIN bak.closed_ambiguous b "
            "ON b.jobs=l.jobs WHERE b.jobs IS NULL OR l.calls>b.calls LIMIT 1"
        ),
    )
    try:
        with closing(_open_readonly(live_path, timeout=0.2)) as db:
            db.execute("ATTACH DATABASE ? AS bak", (backup_path.resolve().as_uri() + "?mode=ro",))
            db.execute("BEGIN")
            try:
                for sql in queries:
                    if db.execute(sql).fetchone() is not None:
                        return True
                live_late = db.execute(
                    "SELECT calls,fresh_in,cache_read,cache_write,out "
                    "FROM main.late_calls WHERE id=1"
                ).fetchone()
                if live_late is not None:
                    bak_late = db.execute(
                        "SELECT calls,fresh_in,cache_read,cache_write,out "
                        "FROM bak.late_calls WHERE id=1"
                    ).fetchone()
                    live_vals = (live_late[0], *(int(v) for v in live_late[1:]))
                    bak_vals = (
                        (0, 0, 0, 0, 0)
                        if bak_late is None
                        else (bak_late[0], *(int(v) for v in bak_late[1:]))
                    )
                    if any(lv > bv for lv, bv in zip(live_vals, bak_vals)):
                        return True
                if _has_table(db, "main", "hub_closing"):
                    live_run = db.execute(
                        "SELECT last_run_at FROM main.hub_closing WHERE id=1"
                    ).fetchone()
                    bak_run = (
                        db.execute("SELECT last_run_at FROM bak.hub_closing WHERE id=1").fetchone()
                        if _has_table(db, "bak", "hub_closing")
                        else None
                    )
                    live_ts = live_run[0] if live_run else None
                    bak_ts = bak_run[0] if bak_run else None
                    if live_ts is not None and (bak_ts is None or live_ts > bak_ts):
                        return True
                return False
            finally:
                db.rollback()
    except (sqlite3.Error, OSError, ValueError):
        raise RestoreRefusedError(
            "could not compare live hub database against backup; refusing restore"
        ) from None


def _highest_generation(db):
    highest = 0
    for sql in (
        "SELECT MAX(generation) FROM computers",
        "SELECT MAX(generation) FROM receipts",
        "SELECT MAX(generation) FROM calls",
        "SELECT MAX(generation) FROM session_copies",
    ):
        value = db.execute(sql).fetchone()[0]
        if value is not None and value > highest:
            highest = value
    return highest


def _stage_restored_db(backup_path, staged_path):
    """Copy backup into a private standalone file and ensure daily closing is turned off."""
    _online_copy(backup_path, staged_path)
    try:
        with closing(sqlite3.connect(str(staged_path), timeout=30)) as dst:
            dst.executescript(hub_store.SCHEMA)
            dst.execute(f"PRAGMA user_version={hub_store.LAYOUT}")
            dst.execute(
                "INSERT INTO hub_closing(id,enabled) VALUES(1,0) "
                "ON CONFLICT(id) DO UPDATE SET enabled=0"
            )
            dst.commit()
            dst.execute("PRAGMA journal_mode=DELETE")
            _validate_open_hub_db(dst)
            if hub_store.closing_enabled(dst):
                raise HubServiceError("failed to turn closing off in restored database")
            highest = _highest_generation(dst)
        os.chmod(staged_path, 0o600)
        _fsync_file(staged_path)
        return highest
    except BaseException:
        _unlink_quiet(staged_path)
        _unlink_quiet(Path(str(staged_path) + "-wal"))
        _unlink_quiet(Path(str(staged_path) + "-shm"))
        raise


def _copy_raw_private(src_path, dst_path):
    _create_private_file(dst_path)
    try:
        with open(src_path, "rb") as src, open(dst_path, "wb") as dst:
            shutil.copyfileobj(src, dst)
            dst.flush()
            os.fsync(dst.fileno())
        os.chmod(dst_path, 0o600)
    except BaseException:
        _unlink_quiet(dst_path)
        raise


def _preserve_live_store(live_path, live_state, now):
    """Always leave a 0600 copy of an existing live store before replacing it."""
    wal_path = Path(str(live_path) + "-wal")
    if live_state == "missing" and not wal_path.exists():
        return None
    label = f"{live_path.name}.before-restore-{_timestamp_label(now)}"
    saved_path = _unique_path(live_path.parent, label, "")
    if live_state == "healthy":
        _online_copy(live_path, saved_path)
    elif live_path.exists():
        _copy_raw_private(live_path, saved_path)
        if wal_path.is_file():
            _copy_raw_private(wal_path, Path(str(saved_path) + "-wal"))
    else:
        _copy_raw_private(wal_path, Path(str(saved_path) + "-wal"))
        saved_path = Path(str(saved_path) + "-wal")
    _fsync_dir(live_path.parent)
    return saved_path


def restore(
    database,
    backup_file,
    *,
    discard_newer=False,
    before_swap=None,
    now=None,
):
    """Restore hub.db from a verified backup, keeping a copy of live and turning closing off.

    ``before_swap`` is the integration seam for access.db (not built yet): if supplied,
    it is called with ``(database=..., backup_file=..., highest_generation=...)`` right
    before hub.db is replaced. If it raises, hub.db is left untouched.
    """
    target = Path(database).resolve()
    source = Path(backup_file).resolve()
    if source == target:
        raise RestoreRefusedError("cannot restore a hub database onto itself")
    _verify_hub_db(source)
    if not target.parent.exists():
        _ensure_private_dir(target.parent)

    live_state = _inspect_live_state(target)
    if live_state == "healthy":
        if _live_has_newer_data(target, source):
            if not discard_newer:
                raise RestoreRefusedError(
                    "live hub database has newer data than the backup; "
                    "pass --discard-newer to replace it"
                )
            live_state = "newer"

    staged_path = target.parent / f".hub-restore-{uuid.uuid4().hex}.tmp"
    highest_generation = _stage_restored_db(source, staged_path)
    try:
        saved_copy = _preserve_live_store(
            target, "healthy" if live_state == "newer" else live_state, now
        )
        if before_swap is not None:
            before_swap(
                database=target,
                backup_file=source,
                highest_generation=highest_generation,
            )
        _unlink_quiet(Path(str(target) + "-wal"))
        _unlink_quiet(Path(str(target) + "-shm"))
        os.replace(staged_path, target)
        _fsync_dir(target.parent)
    except BaseException:
        _unlink_quiet(staged_path)
        raise

    return dict(
        database=str(target),
        restored_from=str(source),
        replaced_copy=str(saved_copy) if saved_copy is not None else None,
        closing_enabled=False,
        live_state=live_state,
        highest_generation=highest_generation,
    )


def enable_closing(database):
    """Turn daily closing back on after restore catch-up is complete."""
    target = Path(database).resolve()
    _verify_hub_db(target)
    with closing(hub_store.connect(target)) as db:
        hub_store.set_closing_enabled(db, True)
    return dict(database=str(target), closing_enabled=True)
