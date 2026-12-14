"""Online backup, safe restore, and closing toggle for the self-hosted hub store.

This module manages hub.db only. access.db (resync marking and token revocations)
is not built yet; restore exposes a ``before_swap`` hook where access.db will run
before hub.db is replaced.
"""

import hashlib
import json
import os
import shutil
import sqlite3
import time
import uuid
from contextlib import closing
from pathlib import Path

from . import hub_store

KEEP_BACKUPS = 7
MIN_FREE_BYTES = hub_store.MIN_FREE_BYTES
BACKUP_PAGES = -1
MANIFEST_NAME = ".hub-manifest.json"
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
    missing = []
    probe = path
    while not probe.exists() and probe != probe.parent:
        missing.append(probe)
        probe = probe.parent
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(path, 0o700)
    for created in reversed(missing):
        _fsync_dir(created.parent)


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
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _file_sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as stream:
        while True:
            chunk = stream.read(64 * 1024)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def _same_file(left, right):
    try:
        if left.resolve() == right.resolve():
            return True
        return os.path.samefile(left, right)
    except OSError:
        return False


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


def _has_table(db, schema, table):
    return (
        db.execute(
            f"SELECT 1 FROM {schema}.sqlite_master WHERE type='table' AND name=?", (table,)
        ).fetchone()
        is not None
    )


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


def _backup_data_rank(db):
    """Monotonic real-data progress tuple for ranking backups independently of wall clock."""
    delivered = db.execute("SELECT COALESCE(SUM(last - first + 1), 0) FROM receipts").fetchone()[0]
    jobs_count, jobs_rev = db.execute(
        "SELECT COUNT(*), COALESCE(SUM(revision), 0) FROM hub_jobs"
    ).fetchone()
    reviews_count, reviews_rev = db.execute(
        "SELECT COUNT(*), COALESCE(SUM(revision), 0) FROM hub_reviews"
    ).fetchone()
    closed_jobs = db.execute("SELECT COUNT(*) FROM closed_jobs").fetchone()[0]
    closed_calls = db.execute("SELECT COUNT(*) FROM closed_calls").fetchone()[0]
    late_row = db.execute("SELECT calls FROM late_calls WHERE id=1").fetchone()
    late_calls = late_row[0] if late_row else 0
    max_gen = _highest_generation(db)
    calls_count, max_ts = db.execute("SELECT COUNT(*), COALESCE(MAX(ts), 0) FROM calls").fetchone()
    last_run = 0
    if _has_table(db, "main", "hub_closing"):
        run_row = db.execute("SELECT last_run_at FROM hub_closing WHERE id=1").fetchone()
        if run_row and run_row[0] is not None:
            last_run = run_row[0]
    total_progress = (
        delivered
        + jobs_count
        + jobs_rev
        + reviews_count
        + reviews_rev
        + closed_jobs
        + closed_calls
        + late_calls
    )
    return [total_progress, max_gen, max_ts, calls_count, last_run]


def _online_copy_from_conn(src, dst_path):
    """Copy an open SQLite database connection into a standalone 0600 file and verify it."""
    _create_private_file(dst_path)
    started_tx = not src.in_transaction
    try:
        with closing(sqlite3.connect(str(dst_path), timeout=30)) as dst:
            # dst is a disposable private temp file unlinked on error and fsynced before replace.
            dst.execute("PRAGMA synchronous=OFF")
            dst.execute(f"PRAGMA cache_size=-{hub_store.CACHE_KIB}")
            try:
                if started_tx:
                    # Pin a WAL read snapshot only during the one-step copy so checkpoints proceed.
                    src.execute("BEGIN")
                    src.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()
                src.backup(dst, pages=BACKUP_PAGES)
            finally:
                if started_tx and src.in_transaction:
                    try:
                        src.rollback()
                    except sqlite3.Error:
                        pass
            dst.execute("PRAGMA journal_mode=DELETE")
            dst.execute("PRAGMA synchronous=FULL")
            _validate_open_hub_db(dst)
            rank = _backup_data_rank(dst)
        os.chmod(dst_path, 0o600)
        _fsync_file(dst_path)
        return rank
    except BaseException:
        _unlink_quiet(dst_path)
        _unlink_quiet(Path(str(dst_path) + "-wal"))
        _unlink_quiet(Path(str(dst_path) + "-shm"))
        raise


def _online_copy(src_path, dst_path):
    """Copy a SQLite database online into a standalone 0600 file and verify it."""
    with closing(_open_readonly(src_path)) as src:
        return _online_copy_from_conn(src, dst_path)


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


def _load_manifest(backup_dir):
    path = backup_dir / MANIFEST_NAME
    if not path.exists():
        return {"version": 1, "seq": 0, "backups": []}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise HubServiceError("backup manifest is invalid") from None
    if (
        not isinstance(data, dict)
        or data.get("version") != 1
        or type(data.get("seq")) is not int
        or data["seq"] < 0
        or not isinstance(data.get("backups"), list)
    ):
        raise HubServiceError("backup manifest is invalid")
    entries = []
    for item in data["backups"]:
        if (
            not isinstance(item, dict)
            or not isinstance(item.get("name"), str)
            or "/" in item["name"]
            or "\\" in item["name"]
            or type(item.get("seq")) is not int
            or not isinstance(item.get("sha256"), str)
            or not isinstance(item.get("rank"), list)
            or not all(type(value) is int for value in item["rank"])
        ):
            raise HubServiceError("backup manifest entry is invalid")
        entries.append(item)
    return {"version": 1, "seq": data["seq"], "backups": entries}


def _save_manifest(backup_dir, manifest):
    tmp_path = backup_dir / f".hub-manifest-{uuid.uuid4().hex}.tmp"
    _create_private_file(tmp_path)
    try:
        payload = (json.dumps(manifest, sort_keys=True) + "\n").encode("utf-8")
        with open(tmp_path, "wb") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(tmp_path, 0o600)
        os.replace(tmp_path, backup_dir / MANIFEST_NAME)
        _fsync_dir(backup_dir)
    except BaseException:
        _unlink_quiet(tmp_path)
        raise


def _entry_key(entry):
    return (tuple(entry["rank"]), entry["seq"])


def _backup_files(backup_dir):
    manifest = _load_manifest(backup_dir)
    present = [entry for entry in manifest["backups"] if (backup_dir / entry["name"]).is_file()]
    present.sort(key=_entry_key)
    return [backup_dir / entry["name"] for entry in present]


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
    manifest = _load_manifest(destination)

    needed = _ledger_size(source) + min_free_bytes
    free = shutil.disk_usage(destination).free
    if free < needed:
        raise BackupSkippedError(
            f"backup skipped: {free} bytes free, need at least {needed} bytes "
            f"(ledger size plus {min_free_bytes} bytes free)"
        )

    tmp_path = destination / f".hub-backup-{uuid.uuid4().hex}.tmp"
    try:
        rank = _online_copy(source, tmp_path)
        digest = _file_sha256(tmp_path)
        final_path = _unique_path(destination, f"hub-{_timestamp_label(now)}", ".db")
        os.replace(tmp_path, final_path)
        _fsync_dir(destination)
    except BaseException:
        _unlink_quiet(tmp_path)
        raise

    seq = manifest["seq"] + 1
    new_entry = {"name": final_path.name, "seq": seq, "sha256": digest, "rank": rank}
    candidates = []
    for entry in manifest["backups"]:
        candidate = destination / entry["name"]
        if not candidate.is_file() or candidate == final_path:
            continue
        # Never prune the live database or any file whose contents were not written by this tool.
        if _same_file(candidate, source):
            continue
        if _file_sha256(candidate) != entry["sha256"]:
            continue
        candidates.append(entry)

    candidates.sort(key=_entry_key)
    keep_older = max(0, keep - 1)
    cut = max(0, len(candidates) - keep_older)
    to_prune = candidates[:cut]
    kept_older = candidates[cut:] if keep_older else []

    pruned = []
    for old in to_prune:
        old_path = destination / old["name"]
        if old_path == final_path or _same_file(old_path, source):
            continue
        old_path.unlink()
        pruned.append(str(old_path))
    if pruned:
        _fsync_dir(destination)

    kept_entries = sorted([*kept_older, new_entry], key=_entry_key)
    _save_manifest(destination, {"version": 1, "seq": seq, "backups": kept_entries})
    return dict(
        path=str(final_path),
        backup_dir=str(destination),
        kept=[str(destination / entry["name"]) for entry in kept_entries],
        pruned=pruned,
    )


def _acquire_exclusive(database):
    """Hold an exclusive lock on live hub.db and checkpoint its WAL so no writer can commit."""
    try:
        conn = sqlite3.connect(Path(database).resolve().as_uri(), uri=True, timeout=0.1)
    except sqlite3.Error as error:
        if _is_busy_error(error):
            raise RestoreRefusedError(
                "hub database is in use; stop the hub server before restoring"
            ) from None
        raise RestoreRefusedError("could not open live hub database for restore") from None
    try:
        conn.execute("PRAGMA main.locking_mode=EXCLUSIVE")
        conn.execute("BEGIN EXCLUSIVE")
        conn.commit()
        conn.execute("PRAGMA main.wal_checkpoint(TRUNCATE)")
        return conn
    except sqlite3.Error as error:
        conn.close()
        if _is_busy_error(error):
            raise RestoreRefusedError(
                "hub database is in use; stop the hub server before restoring"
            ) from None
        raise RestoreRefusedError("could not lock live hub database for restore") from None
    except BaseException:
        conn.close()
        raise


def _inspect_live_state(live_path):
    """Classify live hub.db as missing, empty, corrupt, or healthy without modifying corrupt files."""
    if not live_path.exists():
        return "missing"
    if not live_path.is_file():
        raise RestoreRefusedError("live hub database path is not a regular file")
    if live_path.stat().st_size == 0:
        return "empty"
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
    return "healthy"


def _live_has_newer_data_on(db, backup_path):
    """True if healthy live hub.db (already exclusively locked) has data not in backup_path."""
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
    attached = False
    try:
        db.execute("ATTACH DATABASE ? AS bak", (backup_path.resolve().as_uri() + "?mode=ro",))
        attached = True
        for sql in queries:
            if db.execute(sql).fetchone() is not None:
                return True
        live_late = db.execute(
            "SELECT calls,fresh_in,cache_read,cache_write,out FROM main.late_calls WHERE id=1"
        ).fetchone()
        if live_late is not None:
            bak_late = db.execute(
                "SELECT calls,fresh_in,cache_read,cache_write,out FROM bak.late_calls WHERE id=1"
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
            live_run = db.execute("SELECT last_run_at FROM main.hub_closing WHERE id=1").fetchone()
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
    except (sqlite3.Error, OSError, ValueError):
        raise RestoreRefusedError(
            "could not compare live hub database against backup; refusing restore"
        ) from None
    finally:
        if attached:
            try:
                db.execute("DETACH DATABASE bak")
            except sqlite3.Error:
                pass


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


def _is_empty_db(db):
    layout = db.execute("PRAGMA user_version").fetchone()[0]
    has_object = db.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone() is not None
    return layout == 0 and not has_object


def _ensure_target_file(target):
    """Create an empty 0600 file if missing; return True iff this call created it."""
    try:
        fd = os.open(target, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
    except FileExistsError:
        return False
    os.close(fd)
    return True


def _preserve_live_store(live_path, live_state, now, lock_conn=None):
    """Always leave a 0600 copy of an existing live store before replacing it."""
    wal_path = Path(str(live_path) + "-wal")
    if live_state == "missing" and not wal_path.exists():
        return None
    label = f"{live_path.name}.before-restore-{_timestamp_label(now)}"
    saved_path = _unique_path(live_path.parent, label, "")
    if lock_conn is not None:
        _online_copy_from_conn(lock_conn, saved_path)
    elif live_state == "empty":
        # Preserve the original 0-byte file without opening live_path (closing a second fd
        # on the same inode in this process would drop SQLite's POSIX fcntl exclusive lock).
        _create_private_file(saved_path)
        _fsync_file(saved_path)
        if wal_path.is_file():
            _copy_raw_private(wal_path, Path(str(saved_path) + "-wal"))
    elif live_state != "missing" and live_path.exists():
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

    When live hub.db is healthy, missing, or an empty 0-byte file, an exclusive SQLite lock
    is held on the target inode from content re-check through preserving any live copy,
    running ``before_swap``, and restoring in-place via SQLite's backup API so no writer can
    commit in the window and be lost. ``os.replace`` is used only for a corrupt file that
    SQLite cannot open. ``before_swap`` is the integration seam for access.db (not built yet).
    """
    target = Path(database).resolve()
    source = Path(backup_file).resolve()
    if _same_file(source, target):
        raise RestoreRefusedError("cannot restore a hub database onto itself")
    _verify_hub_db(source)
    if not target.parent.exists():
        _ensure_private_dir(target.parent)

    live_state = _inspect_live_state(target)
    created_target = False
    lock_conn = None
    staged_path = target.parent / f".hub-restore-{uuid.uuid4().hex}.tmp"
    try:
        if live_state in ("missing", "empty", "healthy"):
            if live_state == "missing":
                created_target = _ensure_target_file(target)
            lock_conn = _acquire_exclusive(target)
            if _is_empty_db(lock_conn):
                live_state = "missing" if created_target else "empty"
            else:
                try:
                    _validate_open_hub_db(lock_conn)
                except HubServiceError:
                    raise RestoreRefusedError(
                        "live hub database changed before lock; refusing restore"
                    ) from None
                live_state = "healthy"
                if _live_has_newer_data_on(lock_conn, source):
                    if not discard_newer:
                        raise RestoreRefusedError(
                            "live hub database has newer data than the backup; "
                            "pass --discard-newer to replace it"
                        )
                    live_state = "newer"

        highest_generation = _stage_restored_db(source, staged_path)
        preserve_conn = lock_conn if live_state in ("healthy", "newer") else None
        saved_copy = _preserve_live_store(target, live_state, now, lock_conn=preserve_conn)
        if before_swap is not None:
            before_swap(
                database=target,
                backup_file=source,
                highest_generation=highest_generation,
            )
        if lock_conn is not None:
            # Restore into the existing database file while holding the exclusive SQLite lock,
            # so any waiting process sees the restored pages on the same inode rather than
            # replaying an old-inode WAL or losing a commit across os.replace.
            if live_state in ("missing", "empty"):
                _unlink_quiet(Path(str(target) + "-wal"))
                _unlink_quiet(Path(str(target) + "-shm"))
            with closing(_open_readonly(staged_path)) as staged_src:
                staged_src.backup(lock_conn)
            lock_conn.execute("PRAGMA main.wal_checkpoint(TRUNCATE)")
            _validate_open_hub_db(lock_conn)
            _unlink_quiet(staged_path)
            os.chmod(target, 0o600)
        else:
            _unlink_quiet(Path(str(target) + "-wal"))
            _unlink_quiet(Path(str(target) + "-shm"))
            os.replace(staged_path, target)
    except BaseException:
        _unlink_quiet(staged_path)
        raise
    finally:
        if lock_conn is not None:
            lock_conn.close()
    _fsync_file(target)
    _fsync_dir(target.parent)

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
