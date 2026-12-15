"""Tests for hub.db online backup, safe restore, and closing toggle."""

import io
import json
import os
import sqlite3
import ssl
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import closing, redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from test_hub_end_to_end import HubServerCase
from test_hub_store import TS, accept, batch, call, job, review, setup_hub

from erg import cli, hub_http, hub_meta, hub_scorecard, hub_service, hub_store, store
from erg.hub_clickhouse import ClickHouseClient

OTHER_SESSION = "00000000-0000-4000-8000-000000000022"
NOW = TS + 10 + hub_store.RETENTION_SECONDS + 1


def disk_free(amount):
    return patch.object(
        hub_service.shutil, "disk_usage", return_value=type("Disk", (), {"free": amount})()
    )


def file_mode(path):
    return stat.S_IMODE(os.stat(path).st_mode)


class HubServiceTest(unittest.TestCase):
    def setUp(self):
        setup_hub(self)
        self.backup_dir = self.path.parent / "backups"
        free = disk_free(20 * 1024**3)
        free.start()
        self.addCleanup(free.stop)

    def seed_basic(self):
        accept(self.db, batch([call("x:c1", out=10)]))
        hub_store.accept_work(self.db, [job("j1")])

    def close_live(self):
        hub_store.close(self.db)

    def test_backup_online_checks_permissions_and_keeps_seven(self):
        """Online backup captures open-WAL writes, checks integrity, sets 0700/0600, and keeps 7."""
        self.seed_basic()
        # Keep self.db open (simulating a running hub server with uncheckpointed WAL writes).
        wal = Path(str(self.path) + "-wal")
        self.assertTrue(wal.exists() and wal.stat().st_size > 0)
        expected = hub_scorecard.scorecard(self.db, TS, TS + 1)

        # Plant an unrelated file in backup_dir to verify pruning never deletes foreign files.
        self.backup_dir.mkdir(mode=0o755)
        unrelated = self.backup_dir / "operator-note.txt"
        unrelated.write_text("keep")

        created = []
        for idx in range(9):
            result = hub_service.backup(self.path, self.backup_dir, now=TS + idx)
            created.append(Path(result["path"]))

        self.assertEqual(file_mode(self.backup_dir), 0o700)
        self.assertTrue(unrelated.exists())
        self.assertEqual(len(result["kept"]), 7)
        self.assertEqual([Path(p) for p in result["kept"]], created[-7:])
        for old in created[:2]:
            self.assertFalse(old.exists())

        latest = created[-1]
        self.assertEqual(file_mode(latest), 0o600)
        self.assertFalse(Path(str(latest) + "-wal").exists())
        self.assertFalse(Path(str(latest) + "-shm").exists())
        with closing(store.open_readonly(str(latest))) as snap:
            self.assertEqual(snap.execute("PRAGMA integrity_check").fetchall(), [("ok",)])
            tables = {
                row[0] for row in snap.execute("SELECT name FROM sqlite_master WHERE type='table'")
            }
            self.assertTrue(hub_service.REQUIRED_TABLES <= tables <= hub_service.ALLOWED_TABLES)
            self.assertNotIn("tokens", tables)
            self.assertEqual(hub_scorecard.scorecard(snap, TS, TS + 1), expected)

    def test_backup_skips_when_disk_is_short_and_cleans_up_on_error(self):
        """Low disk skips backup with stderr warning and non-zero exit without pruning old backups."""
        self.seed_basic()
        first = Path(hub_service.backup(self.path, self.backup_dir, now=TS)["path"])
        needed = hub_service._ledger_size(self.path) + hub_service.MIN_FREE_BYTES

        with disk_free(needed - 1):
            with self.assertRaises(hub_service.BackupSkippedError):
                hub_service.backup(self.path, self.backup_dir, now=TS + 1)
            stderr = io.StringIO()
            with redirect_stderr(stderr):
                with self.assertRaises(SystemExit) as exited:
                    cli.main(
                        [
                            "hub",
                            "backup",
                            "--database",
                            str(self.path),
                            "--backup-dir",
                            str(self.backup_dir),
                        ]
                    )
            self.assertNotEqual(exited.exception.code, 0)
            self.assertIn("backup skipped", stderr.getvalue())
            self.assertEqual(hub_service._backup_files(self.backup_dir), [first])

        # Exact boundary succeeds.
        with disk_free(needed):
            second = Path(hub_service.backup(self.path, self.backup_dir, now=TS + 2)["path"])
        self.assertEqual(hub_service._backup_files(self.backup_dir), [first, second])

        # A mid-copy failure leaves no temp file and preserves existing backups.
        with patch.object(hub_service, "_online_copy", side_effect=RuntimeError("boom")):
            with self.assertRaises(RuntimeError):
                hub_service.backup(self.path, self.backup_dir, now=TS + 3)
        self.assertEqual(
            [p.name for p in self.backup_dir.iterdir() if p.name.startswith(".hub-backup-")], []
        )
        self.assertEqual(hub_service._backup_files(self.backup_dir), [first, second])

    def test_backup_raises_when_directory_fsync_fails_after_rename(self):
        self.seed_basic()
        real_replace = hub_service.os.replace
        real_fsync_dir = hub_service._fsync_dir
        renamed = []

        def track_replace(src, dst):
            real_replace(src, dst)
            renamed.append((src, dst))

        def fail_post_rename_dir_fsync(path):
            if renamed:
                raise OSError(5, "simulated post-rename directory fsync error")
            return real_fsync_dir(path)

        with patch.object(hub_service.os, "replace", side_effect=track_replace), patch.object(
            hub_service, "_fsync_dir", side_effect=fail_post_rename_dir_fsync
        ):
            with self.assertRaises(OSError):
                hub_service.backup(self.path, self.backup_dir, now=TS)
        self.assertEqual(len(renamed), 1)
        self.assertTrue(Path(renamed[0][1]).is_file())
        # Ensuring the backup directory fsyncs its parent both on creation and on retry.
        fresh_dir = self.backup_dir / "nested" / "copies"
        for attempt in range(2):
            with patch.object(hub_service, "_fsync_dir", wraps=hub_service._fsync_dir) as fsync_dir:
                hub_service.backup(self.path, fresh_dir, now=TS + 1 + attempt)
            synced = [call.args[0] for call in fsync_dir.call_args_list]
            self.assertIn(fresh_dir.parent, synced)

    def test_backup_pins_snapshot_for_copy_only_and_excludes_later_writes(self):
        """Backup pins a snapshot only for the one-step copy and excludes writes committed after."""
        self.seed_basic()
        snapshot_pinned = threading.Event()
        writer_committed = threading.Event()
        observed = []
        post_copy_in_tx = []
        errors = []
        opened = []

        class RecordingConnection(sqlite3.Connection):
            def backup(self, target, *, pages=-1, progress=None, name="main", sleep=0.25):
                observed.append((self.in_transaction, pages))
                snapshot_pinned.set()
                if not writer_committed.wait(timeout=5):
                    raise TimeoutError("writer did not commit after snapshot pin")
                return super().backup(
                    target, pages=pages, progress=progress, name=name, sleep=sleep
                )

        def open_recording(path, *, timeout=30.0):
            conn = sqlite3.connect(
                Path(path).resolve().as_uri() + "?mode=ro",
                uri=True,
                timeout=timeout,
                factory=RecordingConnection,
            )
            conn.execute("PRAGMA query_only=ON")
            opened.append(conn)
            return conn

        real_validate = hub_service._validate_open_hub_db
        real_rank = hub_service._backup_data_rank
        real_fsync = hub_service._fsync_file

        def record_validate(db):
            post_copy_in_tx.append(("validate", opened[0].in_transaction))
            return real_validate(db)

        def record_rank(db):
            post_copy_in_tx.append(("rank", opened[0].in_transaction))
            return real_rank(db)

        def record_fsync(path):
            post_copy_in_tx.append(("fsync", opened[0].in_transaction))
            return real_fsync(path)

        def writer():
            try:
                if not snapshot_pinned.wait(timeout=5):
                    raise TimeoutError("backup did not pin snapshot")
                conn = hub_store.connect(self.path)
                try:
                    accept(conn, batch([call("x:after-pin", out=99)], first=2, revision=2))
                finally:
                    hub_store.close(conn)
            except BaseException as error:
                errors.append(error)
            finally:
                writer_committed.set()

        thread = threading.Thread(target=writer)
        thread.start()
        try:
            with patch.object(
                hub_service, "_open_readonly", side_effect=open_recording
            ), patch.object(
                hub_service, "_validate_open_hub_db", side_effect=record_validate
            ), patch.object(
                hub_service, "_backup_data_rank", side_effect=record_rank
            ), patch.object(hub_service, "_fsync_file", side_effect=record_fsync):
                result = hub_service.backup(self.path, self.backup_dir, now=TS)
        finally:
            thread.join()

        self.assertEqual(errors, [])
        self.assertEqual(observed, [(True, -1)])
        self.assertEqual(post_copy_in_tx, [("validate", False), ("rank", False), ("fsync", False)])
        with closing(store.open_readonly(result["path"])) as snap:
            self.assertEqual(snap.execute("SELECT COUNT(*) FROM calls").fetchone()[0], 1)
            self.assertEqual(hub_scorecard.scorecard(snap, TS, TS + 1)["rows"][0]["out"], 10)
        self.assertEqual(hub_scorecard.scorecard(self.db, TS, TS + 1)["rows"][0]["out"], 109)

    def test_restore_refuses_newer_data(self):
        """Restore refuses when healthy live hub.db has received batches, work, or closings since backup."""
        cases = ("batch", "job_revision", "review", "closing")
        for kind in cases:
            with self.subTest(kind=kind):
                setup_hub(self)
                self.backup_dir = self.path.parent / "backups"
                with disk_free(20 * 1024**3):
                    self.seed_basic()
                    backup_file = Path(
                        hub_service.backup(self.path, self.backup_dir, now=TS)["path"]
                    )

                if kind == "batch":
                    accept(self.db, batch([call("x:c2", out=7)], first=2, revision=2))
                elif kind == "job_revision":
                    hub_store.accept_work(self.db, [job("j1", revision=2, outcome="failed")])
                elif kind == "review":
                    hub_store.accept_work(self.db, [review()])
                elif kind == "closing":
                    hub_store.close_expired(self.db, NOW)
                self.close_live()

                hook_called = []
                with self.assertRaises(hub_service.RestoreRefusedError):
                    hub_service.restore(
                        self.path,
                        backup_file,
                        before_swap=lambda **kw: hook_called.append(kw),
                    )
                self.assertEqual(hook_called, [])
                # No pre-restore copy was created on refusal.
                self.assertEqual(list(self.path.parent.glob("hub.db.before-restore-*")), [])

    def test_restore_discard_newer_keeps_copy_turns_closing_off_and_runs_hook(self):
        """--discard-newer preserves a verified copy of live (with WAL), runs before_swap, and disables closing."""
        self.seed_basic()
        hub_store.set_closing_enabled(self.db, True)
        backup_score = hub_scorecard.scorecard(self.db, TS, TS + 1)
        backup_file = Path(hub_service.backup(self.path, self.backup_dir, now=TS)["path"])

        # Add a newer batch in WAL mode, then simulate an uncheckpointed crash copy of WAL.
        accept(self.db, batch([call("x:newer", out=99)], first=2, revision=2))
        live_score = hub_scorecard.scorecard(self.db, TS, TS + 1)
        self.assertEqual(live_score["rows"][0]["out"], 109)
        wal_bytes = Path(str(self.path) + "-wal").read_bytes()
        self.assertGreater(len(wal_bytes), 0)
        self.close_live()

        # If before_swap raises (e.g. access.db error), live hub.db is left untouched.
        with self.assertRaisesRegex(RuntimeError, "access.db failed"):
            hub_service.restore(
                self.path,
                backup_file,
                discard_newer=True,
                before_swap=lambda **kw: (_ for _ in ()).throw(RuntimeError("access.db failed")),
                now=TS + 10,
            )
        with closing(store.open_readonly(str(self.path))) as db:
            self.assertEqual(hub_scorecard.scorecard(db, TS, TS + 1), live_score)

        # Now run restore with a recording before_swap hook.
        seen_hooks = []
        live_inode = os.stat(self.path).st_ino

        def hook(**kwargs):
            # Live DB has NOT been swapped yet when before_swap runs.
            self.assertEqual(os.stat(self.path).st_ino, live_inode)
            seen_hooks.append(kwargs)

        result = hub_service.restore(
            self.path, backup_file, discard_newer=True, before_swap=hook, now=TS + 20
        )
        self.assertEqual(len(seen_hooks), 1)
        self.assertEqual(seen_hooks[0]["highest_generation"], 1)
        self.assertFalse(result["closing_enabled"])
        self.assertEqual(result["live_state"], "newer")

        # Replaced copy is 0600, passes integrity check, and still contains the discarded live data.
        saved = Path(result["replaced_copy"])
        self.assertTrue(saved.is_file())
        self.assertEqual(file_mode(saved), 0o600)
        with closing(store.open_readonly(str(saved))) as old_db:
            self.assertEqual(old_db.execute("PRAGMA integrity_check").fetchall(), [("ok",)])
            self.assertEqual(hub_scorecard.scorecard(old_db, TS, TS + 1), live_score)

        # Restored hub.db matches backup, has 0600 mode, and has closing turned OFF.
        self.assertEqual(file_mode(self.path), 0o600)
        with closing(store.open_readonly(str(self.path))) as new_db:
            self.assertEqual(hub_scorecard.scorecard(new_db, TS, TS + 1), backup_score)
            self.assertFalse(hub_store.closing_enabled(new_db))
            self.assertFalse(hub_store.status(new_db, now=TS)["closing"]["enabled"])

        # Restoring an older layout-1 backup without hub_closing still leaves closing OFF.
        old_layout_bak = self.path.parent / "pre-closing-backup.db"
        hub_service._online_copy(backup_file, old_layout_bak)
        with closing(sqlite3.connect(str(old_layout_bak))) as conn:
            conn.execute("DROP TABLE hub_closing")
            conn.commit()
        hub_service.restore(self.path, old_layout_bak, now=TS + 30)
        with closing(store.open_readonly(str(self.path))) as new_db:
            self.assertFalse(hub_store.closing_enabled(new_db))

    def test_restore_allows_missing_or_corrupt_live_and_keeps_corrupt_copy(self):
        """Missing, empty, or corrupt live hub.db restores without --discard-newer and keeps any old file."""
        self.seed_basic()
        expected = hub_scorecard.scorecard(self.db, TS, TS + 1)
        backup_file = Path(hub_service.backup(self.path, self.backup_dir, now=TS)["path"])
        self.close_live()

        # 1. Missing live file.
        self.path.unlink()
        res_missing = hub_service.restore(self.path, backup_file, now=TS + 1)
        self.assertEqual(res_missing["live_state"], "missing")
        self.assertIsNone(res_missing["replaced_copy"])
        with closing(store.open_readonly(str(self.path))) as db:
            self.assertEqual(hub_scorecard.scorecard(db, TS, TS + 1), expected)
            self.assertFalse(hub_store.closing_enabled(db))

        # 2. Corrupt live file + stale -wal sidecar.
        corrupt_bytes = b"not a sqlite database at all"
        wal_bytes = b"stale wal junk"
        self.path.write_bytes(corrupt_bytes)
        wal_path = Path(str(self.path) + "-wal")
        wal_path.write_bytes(wal_bytes)
        res_corrupt = hub_service.restore(self.path, backup_file, now=TS + 2)
        self.assertEqual(res_corrupt["live_state"], "corrupt")
        saved = Path(res_corrupt["replaced_copy"])
        self.assertEqual(saved.read_bytes(), corrupt_bytes)
        self.assertEqual(file_mode(saved), 0o600)
        saved_wal = Path(str(saved) + "-wal")
        self.assertEqual(saved_wal.read_bytes(), wal_bytes)
        self.assertEqual(file_mode(saved_wal), 0o600)
        self.assertFalse(wal_path.exists())
        with closing(store.open_readonly(str(self.path))) as db:
            self.assertEqual(hub_scorecard.scorecard(db, TS, TS + 1), expected)
            self.assertFalse(hub_store.closing_enabled(db))

        # 3. 0-byte live file.
        self.path.write_bytes(b"")
        res_empty = hub_service.restore(self.path, backup_file, now=TS + 3)
        self.assertEqual(res_empty["live_state"], "empty")
        self.assertEqual(Path(res_empty["replaced_copy"]).read_bytes(), b"")

    def test_restore_fails_closed_when_busy_unverifiable_or_invalid_backup(self):
        """Active writer, failed comparison, foreign live DB, or bad backup all refuse restore."""
        self.seed_basic()
        backup_file = Path(hub_service.backup(self.path, self.backup_dir, now=TS)["path"])

        # 1. Live hub.db is still open (running server): refused even with --discard-newer.
        with self.assertRaisesRegex(hub_service.RestoreRefusedError, "in use"):
            hub_service.restore(self.path, backup_file, discard_newer=True)
        self.close_live()

        # 2. Cannot restore a file onto itself.
        with self.assertRaises(hub_service.RestoreRefusedError):
            hub_service.restore(self.path, self.path, discard_newer=True)

        # 3. Comparison cannot be completed: fails closed.
        class BrokenAttach(sqlite3.Connection):
            def execute(self, sql, parameters=()):
                if sql.startswith("ATTACH DATABASE"):
                    raise sqlite3.OperationalError("io error")
                return super().execute(sql, parameters)

        def broken_lock(database):
            conn = sqlite3.connect(
                Path(database).resolve().as_uri(), uri=True, timeout=0.1, factory=BrokenAttach
            )
            conn.execute("PRAGMA main.locking_mode=EXCLUSIVE")
            conn.execute("BEGIN EXCLUSIVE")
            conn.commit()
            return conn

        with patch.object(hub_service, "_acquire_exclusive", side_effect=broken_lock):
            with self.assertRaises(hub_service.RestoreRefusedError):
                hub_service.restore(self.path, backup_file)

        # 4. Invalid backup files (missing, corrupt, foreign tables, wrong version).
        corrupt_bak = self.path.parent / "corrupt.db"
        corrupt_bak.write_bytes(b"corrupt")
        foreign_bak = self.path.parent / "foreign.db"
        with closing(sqlite3.connect(str(foreign_bak))) as conn:
            conn.execute("CREATE TABLE tokens(hash BLOB PRIMARY KEY)")
            conn.execute(f"PRAGMA user_version={hub_store.LAYOUT}")
            conn.commit()
        wrong_ver_bak = self.path.parent / "v99.db"
        hub_service._online_copy(backup_file, wrong_ver_bak)
        with closing(sqlite3.connect(str(wrong_ver_bak))) as conn:
            conn.execute("PRAGMA user_version=99")
            conn.commit()
        for bad in (self.path.parent / "nope.db", corrupt_bak, foreign_bak, wrong_ver_bak):
            with self.subTest(bad=bad.name):
                with self.assertRaises(hub_service.HubServiceError):
                    hub_service.restore(self.path, bad, discard_newer=True)

        # 5. Healthy non-hub database at target path: refused, not overwritten.
        with self.assertRaises(hub_service.RestoreRefusedError):
            hub_service.restore(foreign_bak, backup_file, discard_newer=True)

    def test_restore_locks_out_writers_through_swap(self):
        """Writers cannot commit in the window between preserving live and swapping hub.db."""
        self.seed_basic()
        backup_file = Path(hub_service.backup(self.path, self.backup_dir, now=TS)["path"])
        accept(self.db, batch([call("x:c2", out=20)], first=2, revision=2))
        self.close_live()

        write_blocked = []

        def try_late_write(**_kwargs):
            conn = sqlite3.connect(str(self.path), timeout=0.05)
            try:
                try:
                    accept(conn, batch([call("x:c3", out=50)], first=3, revision=3))
                    write_blocked.append(False)
                except (sqlite3.OperationalError, Exception):
                    write_blocked.append(True)
            finally:
                conn.close()

        result = hub_service.restore(
            self.path,
            backup_file,
            discard_newer=True,
            before_swap=try_late_write,
            now=TS + 10,
        )
        self.assertEqual(write_blocked, [True])
        # Preserved copy has c1+c2 (out=30), restored DB has c1 (out=10), no commit lost.
        with closing(store.open_readonly(result["replaced_copy"])) as old_db:
            self.assertEqual(hub_scorecard.scorecard(old_db, TS, TS + 1)["rows"][0]["out"], 30)
        with closing(store.open_readonly(str(self.path))) as new_db:
            self.assertEqual(hub_scorecard.scorecard(new_db, TS, TS + 1)["rows"][0]["out"], 10)

    def test_restore_second_process_writer_cannot_resurrect_discarded_wal(self):
        """A second process blocked longer than restore never replays discarded WAL onto the backup."""
        paths = os.pathsep.join(
            (
                str(Path(__file__).resolve().parent),
                str(Path(hub_store.__file__).resolve().parent.parent),
            )
        )
        env = dict(os.environ, PYTHONPATH=paths)

        for mode in ("stale_batch", "valid_work"):
            with self.subTest(mode=mode):
                setup_hub(self)
                self.backup_dir = self.path.parent / "backups"
                with disk_free(20 * 1024**3):
                    self.seed_basic()
                    backup_file = Path(
                        hub_service.backup(self.path, self.backup_dir, now=TS)["path"]
                    )
                accept(self.db, batch([call("x:c2", out=20)], first=2, revision=2))
                self.close_live()

                if mode == "stale_batch":
                    code = (
                        "import sys; from erg import hub_store; "
                        "from test_hub_store import accept, batch, call; "
                        "hub_store.MIN_FREE_BYTES = 0; "
                        "db = hub_store.connect(sys.argv[1]); "
                        "accept(db, batch([call('x:c3', out=50)], first=3, revision=3)); "
                        "hub_store.close(db)"
                    )
                else:
                    code = (
                        "import sqlite3, sys; from erg import hub_store; "
                        "from test_hub_store import TS, job; "
                        "hub_store.MIN_FREE_BYTES = 0; "
                        "db = sqlite3.connect(sys.argv[1], timeout=10); "
                        "hub_store.accept_work(db, [job('j2', started_at=TS, finished_at=TS + 5)]); "
                        "db.close()"
                    )

                procs = []

                def launch_writer(**_kwargs):
                    proc = subprocess.Popen(
                        [sys.executable, "-c", code, str(self.path)],
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        text=True,
                        env=env,
                    )
                    procs.append(proc)
                    # Let the second process open hub.db and block on the restore lock.
                    time.sleep(0.3)

                result = hub_service.restore(
                    self.path,
                    backup_file,
                    discard_newer=True,
                    before_swap=launch_writer,
                    now=TS + 10,
                )
                _out, err = procs[0].communicate(timeout=15)
                if mode == "stale_batch":
                    self.assertNotEqual(procs[0].returncode, 0, "stale batch should not commit")
                    self.assertIn("resync_required", err)
                else:
                    self.assertEqual(procs[0].returncode, 0, err)

                with closing(store.open_readonly(str(self.path))) as new_db:
                    self.assertEqual(new_db.execute("PRAGMA integrity_check").fetchall(), [("ok",)])
                    self.assertEqual(
                        new_db.execute("SELECT count(*), SUM(out) FROM calls").fetchall(), [(1, 10)]
                    )
                    self.assertEqual(
                        new_db.execute("SELECT delivered_through FROM computers").fetchall(), [(1,)]
                    )
                    self.assertEqual(
                        new_db.execute("SELECT count(*) FROM hub_jobs").fetchone()[0],
                        1 if mode == "stale_batch" else 2,
                    )
                    self.assertFalse(hub_store.closing_enabled(new_db))
                with closing(store.open_readonly(result["replaced_copy"])) as old_db:
                    self.assertEqual(
                        old_db.execute("SELECT count(*), SUM(out) FROM calls").fetchall(), [(2, 30)]
                    )

    def test_restore_missing_or_empty_live_locks_out_second_process_writer(self):
        """A second process cannot commit and lose data during before_swap when live is missing or empty."""
        paths = os.pathsep.join(
            (
                str(Path(__file__).resolve().parent),
                str(Path(hub_store.__file__).resolve().parent.parent),
            )
        )
        env = dict(os.environ, PYTHONPATH=paths)
        code = (
            "import sys; from erg import hub_store; "
            "from test_hub_store import TS, job; "
            "hub_store.MIN_FREE_BYTES = 0; "
            "hub_store.initialize(sys.argv[1]); "
            "db = hub_store.connect(sys.argv[1]); "
            "hub_store.accept_work(db, [job('j2', started_at=TS, finished_at=TS + 5)]); "
            "hub_store.close(db)"
        )

        for initial in ("missing", "empty"):
            with self.subTest(initial=initial):
                setup_hub(self)
                self.backup_dir = self.path.parent / "backups"
                with disk_free(20 * 1024**3):
                    self.seed_basic()
                    backup_file = Path(
                        hub_service.backup(self.path, self.backup_dir, now=TS)["path"]
                    )
                self.close_live()
                if initial == "missing":
                    self.path.unlink()
                else:
                    self.path.write_bytes(b"")

                procs = []

                def launch_writer(**_kwargs):
                    proc = subprocess.Popen(
                        [sys.executable, "-c", code, str(self.path)],
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        text=True,
                        env=env,
                    )
                    procs.append(proc)
                    time.sleep(0.3)

                hub_service.restore(
                    self.path,
                    backup_file,
                    before_swap=launch_writer,
                    now=TS + 10,
                )
                _out, err = procs[0].communicate(timeout=15)
                self.assertEqual(procs[0].returncode, 0, err)

                with closing(store.open_readonly(str(self.path))) as new_db:
                    self.assertEqual(new_db.execute("PRAGMA integrity_check").fetchall(), [("ok",)])
                    self.assertEqual(
                        new_db.execute("SELECT count(*), SUM(out) FROM calls").fetchall(), [(1, 10)]
                    )
                    self.assertEqual(
                        new_db.execute("SELECT count(*) FROM hub_jobs").fetchone()[0],
                        2,
                        "second process commit during before_swap was lost",
                    )
                    self.assertFalse(hub_store.closing_enabled(new_db))

    def test_restore_refusal_never_unlinks_target_created_before_lock(self):
        """A refused restore must never unlink hub.db even if restore created it before locking."""
        self.seed_basic()
        backup_file = Path(hub_service.backup(self.path, self.backup_dir, now=TS)["path"])
        self.close_live()
        self.path.unlink()

        real_acquire = hub_service._acquire_exclusive

        def race_before_lock(database):
            # Another process initializes and commits newer data between creation and lock.
            hub_store.initialize(database)
            with closing(hub_store.connect(database)) as raced:
                accept(raced, batch([call("x:raced", out=99)]))
                hub_store.accept_work(raced, [job("j-raced")])
            return real_acquire(database)

        with patch.object(hub_service, "_acquire_exclusive", side_effect=race_before_lock):
            with self.assertRaises(hub_service.RestoreRefusedError):
                hub_service.restore(self.path, backup_file, now=TS + 10)

        self.assertTrue(self.path.is_file(), "refused restore unlinked live hub.db")
        with closing(store.open_readonly(str(self.path))) as db:
            self.assertEqual(
                db.execute("SELECT count(*), SUM(out) FROM calls").fetchall(), [(1, 99)]
            )

    def test_backup_clock_set_back_keeps_new_backup_and_newest_real_data(self):
        """A clock set backward never prunes the backup just made and keeps newest real data."""
        hub_store.accept_work(self.db, [job("j1")])
        created = []
        for idx in range(1, 8):
            accept(self.db, batch([call(f"x:k{idx}", out=idx)], first=idx, revision=idx))
            res = hub_service.backup(self.path, self.backup_dir, now=TS + 1000 + idx)
            created.append(Path(res["path"]))

        # Clock jumps backward: backup 8 has earlier filename but newest real data (8 calls).
        accept(self.db, batch([call("x:k8", out=8)], first=8, revision=8))
        res8 = hub_service.backup(self.path, self.backup_dir, now=TS - 100_000)
        b8 = Path(res8["path"])
        self.assertTrue(b8.is_file(), "backup just written was pruned")
        self.assertIn(str(b8), res8["kept"])
        self.assertFalse(created[0].exists(), "oldest real-data backup should be pruned")

        # Clock stays backward for backup 9: backup 8 must still stay, backup 2 pruned.
        accept(self.db, batch([call("x:k9", out=9)], first=9, revision=9))
        res9 = hub_service.backup(self.path, self.backup_dir, now=TS - 99_999)
        b9 = Path(res9["path"])
        self.assertTrue(b8.is_file(), "newer real-data backup 8 was pruned after clock jump")
        self.assertTrue(b9.is_file(), "backup 9 just written was pruned")
        self.assertFalse(created[1].exists(), "second-oldest real-data backup should be pruned")
        self.assertEqual(len(res9["kept"]), 7)
        with closing(store.open_readonly(str(b9))) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM calls").fetchone()[0], 9)

    def test_backup_never_deletes_live_db_or_unmanaged_files_named_like_backups(self):
        """Pruning never unlinks the live database or any backup-named file this tool did not write."""
        self.close_live()
        self.backup_dir.mkdir(mode=0o700, exist_ok=True)
        live_path = self.backup_dir / "hub-20200101T000000Z.db"
        foreign_path = self.backup_dir / "hub-20200101T000001Z.db"
        foreign_path.write_bytes(b"operator owned file")

        hub_store.initialize(live_path)
        live_db = hub_store.connect(live_path)
        self.addCleanup(hub_store.close, live_db)
        accept(live_db, batch([call("x:live", out=11)]))
        hub_store.accept_work(live_db, [job("j1")])

        created = []
        for idx in range(8):
            res = hub_service.backup(live_path, self.backup_dir, now=TS + idx)
            created.append(Path(res["path"]))

        self.assertTrue(live_path.is_file(), "live database inside backup_dir was unlinked")
        self.assertTrue(foreign_path.is_file(), "unmanaged file named like a backup was unlinked")
        self.assertEqual(foreign_path.read_bytes(), b"operator owned file")
        self.assertFalse(created[0].exists(), "oldest managed backup should be pruned")
        self.assertEqual(len(res["kept"]), 7)
        with closing(store.open_readonly(str(live_path))) as db:
            self.assertEqual(hub_scorecard.scorecard(db, TS, TS + 1)["rows"][0]["out"], 11)


class HubServiceCLIServerTest(HubServerCase):
    def test_cli_backup_restore_and_closing_on_including_live_server(self):
        """CLI backup, restore, and closing-on work end to end, including closing-on while live."""
        self.append(call("x:cli-1", out=12))
        self.send()
        self.work()
        before = self.score()
        backup_dir = self.root / "backups"

        with disk_free(20 * 1024**3):
            out = io.StringIO()
            with redirect_stdout(out):
                cli.main(
                    [
                        "hub",
                        "backup",
                        "--database",
                        str(self.hub),
                        "--backup-dir",
                        str(backup_dir),
                    ]
                )
            backup_path = json.loads(out.getvalue())["path"]

            # Add newer data while server is running, then stop the server before restore.
            self.append(dict(call("x:cli-2", out=8), session=OTHER_SESSION))
            self.send()
            self.server.shutdown()
            self.server.server_close()

            # Without --discard-newer, CLI restore fails non-zero.
            err = io.StringIO()
            with redirect_stderr(err):
                with self.assertRaises(SystemExit) as exited:
                    cli.main(["hub", "restore", backup_path, "--database", str(self.hub)])
            self.assertNotEqual(exited.exception.code, 0)
            self.assertIn("--discard-newer", err.getvalue())

            # With --discard-newer, CLI restore succeeds, keeps a copy, and turns closing off.
            out = io.StringIO()
            with redirect_stdout(out):
                cli.main(
                    [
                        "hub",
                        "restore",
                        backup_path,
                        "--database",
                        str(self.hub),
                        "--discard-newer",
                    ]
                )
            restored = json.loads(out.getvalue())
            self.assertFalse(restored["closing_enabled"])
            self.assertTrue(Path(restored["replaced_copy"]).is_file())

            status_out = io.StringIO()
            with redirect_stdout(status_out):
                cli.main(["hub", "status", "--database", str(self.hub)])
            self.assertFalse(json.loads(status_out.getvalue())["closing"]["enabled"])

            # Restart server on restored hub.db; run `erg hub closing on` while server is running.
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(self.cert, self.key)
            restarted = hub_http.Server(
                ("127.0.0.1", 0),
                self.hub,
                context,
                {
                    self.send_token: hub_http.Grant("send", self.enrollment, self.machine, 1),
                    self.dispatcher_token: hub_http.Grant("dispatcher"),
                },
            )
            self.addCleanup(restarted.server_close)
            worker = threading.Thread(
                target=restarted.serve_forever, kwargs={"poll_interval": 0.01}
            )
            worker.start()
            self.addCleanup(worker.join)
            self.addCleanup(restarted.shutdown)

            on_out = io.StringIO()
            with redirect_stdout(on_out):
                cli.main(["hub", "closing", "on", "--database", str(self.hub)])
            self.assertTrue(json.loads(on_out.getvalue())["closing_enabled"])

            with closing(store.open_readonly(str(self.hub))) as db:
                self.assertTrue(hub_store.closing_enabled(db))
                self.assertEqual(hub_scorecard.scorecard(db, TS, TS + 1)["rows"][0], before)

            # Turning closing on for a nonexistent DB fails cleanly without creating an empty file.
            missing = self.root / "does-not-exist.db"
            err = io.StringIO()
            with redirect_stderr(err):
                with self.assertRaises(SystemExit) as exited:
                    cli.main(["hub", "closing", "on", "--database", str(missing)])
            self.assertNotEqual(exited.exception.code, 0)
            self.assertFalse(missing.exists())


def _call(key=b"\x11" * 32, generation=1, ts=10):
    return {
        "key": key.hex(),
        "computer": 1,
        "generation": generation,
        "revision": 1,
        "content_hash": (b"\x22" * 32).hex(),
        "ts": ts,
        "deleted": 0,
    }


class BundleClickHouse:
    """In-process calls table that writes BACKUP artifacts into the bundle directory."""

    def __init__(self, root):
        self.root = Path(root)
        self.database = "erg_hub"
        self.table = "calls"
        self.tables = {"calls": []}
        self.parts = 1000
        self.gate = None
        self.fail_restore = False

    def parts_bytes(self):
        return self.parts

    def calls_progress(self):
        live = [row for row in self.tables.get(self.table, []) if not row["deleted"]]
        if not live:
            return 0, 0
        return len(live), max(row["ts"] for row in live)

    def backup_table(self, label):
        snap = [dict(row) for row in self.tables.get(self.table, [])]
        if self.gate is not None:
            self.gate()
        dest = self.root / label
        dest.mkdir(parents=True, exist_ok=True)
        (dest / "rows.bin").write_bytes(json.dumps(snap).encode())

    def restore_table_as(self, label, stage):
        if self.fail_restore:
            raise RuntimeError("restore failed")
        self.tables[stage] = json.loads((self.root / label / "rows.bin").read_text())

    def exchange_tables(self, left, right):
        self.tables[left], self.tables[right] = (
            list(self.tables.get(right, [])),
            list(self.tables.get(left, [])),
        )

    def rename_table(self, old, new):
        self.tables[new] = self.tables.pop(old)

    def drop_table(self, name):
        self.tables.pop(name, None)

    def table_exists(self, name):
        return name in self.tables

    def calls_are_newer(self, stage, closed_keys):
        closed = {key.hex() if isinstance(key, bytes) else key for key in closed_keys}
        staged = {
            (row["key"], row["computer"]): row
            for row in self.tables.get(stage, [])
            if not row["deleted"]
        }
        for row in self.tables.get(self.table, []):
            if row["deleted"]:
                continue
            other = staged.get((row["key"], row["computer"]))
            if other is None:
                if row["key"] not in closed:
                    return True
                continue
            if row["generation"] > other["generation"] or (
                row["generation"] == other["generation"] and row["revision"] > other["revision"]
            ):
                return True
            if (
                row["revision"] == other["revision"]
                and row["content_hash"] != other["content_hash"]
            ):
                return True
        return False


def _open_meta(test):
    scratch = tempfile.TemporaryDirectory()
    test.addCleanup(scratch.cleanup)
    path = Path(scratch.name) / "meta.db"
    meta = hub_meta.MetaStore(path)
    meta.initialize()
    test.addCleanup(meta.close)
    with meta.write() as db:
        db.execute("INSERT INTO computers(machine,generation,delivered_through) VALUES('m',1,1)")
        db.execute(
            "INSERT INTO receipts VALUES(1,1,?, ?,1,1)",
            (b"\x01" * 16, b"\x02" * 32),
        )
    return meta, path


def _generations(path):
    with closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True)) as db:
        return [row[0] for row in db.execute("SELECT generation FROM receipts ORDER BY 1")]


def _computer_generation(path):
    with closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True)) as db:
        return db.execute("SELECT generation FROM computers").fetchone()[0]


def _stop_meta(meta):
    """Restore takes the same exclusive lock as a stopped hub server."""
    meta.close()


class HybridServiceTest(unittest.TestCase):
    def setUp(self):
        free = disk_free(20 * 1024**3)
        free.start()
        self.addCleanup(free.stop)

    def test_clickhouse_statements_name_the_staged_backup(self):
        client = ClickHouseClient.__new__(ClickHouseClient)
        client.database = "erg_hub"
        client.table = "calls"
        seen = []

        def command(sql):
            seen.append(sql)

        def query_tsv(sql, params=None):
            seen.append(sql)
            if sql.startswith("SELECT count(), max"):
                return [["2", "40"]]
            if sql.startswith("SELECT sum"):
                return [["\\N"]]
            if sql.startswith("SELECT count() FROM system.tables"):
                return [["1"]]
            return []

        client.command = command
        client.query_tsv = query_tsv
        client.backup_table("hub-20261215T000000Z/calls")
        client.restore_table_as("hub-20261215T000000Z/calls", "calls_restore_ab")
        client.exchange_tables("calls", "calls_restore_ab")
        client.rename_table("calls_restore_ab", "calls")
        client.drop_table("calls_restore_ab")
        self.assertEqual(client.parts_bytes(), 0)
        self.assertEqual(client.calls_progress(), (2, 40))
        self.assertTrue(client.table_exists("calls"))
        self.assertFalse(client.calls_are_newer("calls_restore_ab", []))
        self.assertEqual(
            seen[:5],
            [
                "BACKUP TABLE erg_hub.calls TO Disk('backups', 'hub-20261215T000000Z/calls')",
                "RESTORE TABLE erg_hub.calls AS erg_hub.calls_restore_ab "
                "FROM Disk('backups', 'hub-20261215T000000Z/calls')",
                "EXCHANGE TABLES erg_hub.calls AND erg_hub.calls_restore_ab",
                "RENAME TABLE erg_hub.calls_restore_ab TO erg_hub.calls",
                "DROP TABLE IF EXISTS erg_hub.calls_restore_ab",
            ],
        )
        with self.assertRaises(ValueError):
            client.backup_table("../calls")

    def test_backup_under_writes_keeps_seven_and_skips_when_space_is_short(self):
        _meta, path = _open_meta(self)
        access = path.parent / "access.db"
        access.write_bytes(b"tokens")
        backup_dir = path.parent / "backups"
        backup_dir.mkdir()
        (backup_dir / "access.db").write_bytes(b"do-not-touch")
        note = backup_dir / "operator-note.txt"
        note.write_text("keep")
        ch = BundleClickHouse(backup_dir.resolve())
        ch.tables["calls"] = [_call()]
        started, finished, errors = threading.Event(), threading.Event(), []

        def gate():
            started.set()
            if not finished.wait(5):
                raise TimeoutError("writer")

        def writer():
            try:
                if not started.wait(5):
                    raise TimeoutError("backup")
                conn = sqlite3.connect(path)
                conn.execute("PRAGMA busy_timeout=2000")
                conn.execute(
                    "INSERT INTO receipts VALUES(1,2,?, ?,2,2)",
                    (b"\x09" * 16, b"\x02" * 32),
                )
                conn.commit()
                conn.close()
                ch.tables["calls"].append(_call(b"\x33" * 32, generation=2, ts=99))
            except BaseException as error:
                errors.append(repr(error))
            finally:
                finished.set()

        ch.gate = gate
        thread = threading.Thread(target=writer)
        thread.start()
        try:
            first = Path(hub_service.backup(path, backup_dir, now=TS, clickhouse=ch)["path"])
        finally:
            thread.join()
        ch.gate = None
        self.assertEqual(errors, [])
        self.assertEqual(_generations(first / "meta.db"), [1])
        self.assertEqual(_generations(path), [1, 2])
        saved = json.loads((first / "calls" / "rows.bin").read_text())
        self.assertEqual([row["key"] for row in saved], [_call()["key"]])
        self.assertEqual(file_mode(backup_dir), 0o700)
        self.assertEqual(file_mode(first), 0o700)
        self.assertEqual(file_mode(first / "meta.db"), 0o600)
        self.assertEqual(file_mode(first / "manifest.json"), 0o600)
        self.assertEqual(access.read_bytes(), b"tokens")
        self.assertEqual((backup_dir / "access.db").read_bytes(), b"do-not-touch")

        created = [first]
        for idx in range(1, 9):
            created.append(
                Path(hub_service.backup(path, backup_dir, now=TS + idx, clickhouse=ch)["path"])
            )
        result_kept = [Path(item) for item in hub_service._backup_files(backup_dir)]
        self.assertEqual(result_kept, created[-7:])
        self.assertFalse(created[0].exists())
        self.assertTrue(note.exists())

        needed = hub_service._ledger_size(path) + ch.parts + 100
        with disk_free(needed - 1):
            with self.assertRaises(hub_service.BackupSkippedError):
                hub_service.backup(path, backup_dir, now=TS + 20, clickhouse=ch, min_free_bytes=100)
        self.assertFalse(any(item.name.startswith("hubtmp-") for item in backup_dir.iterdir()))

    def test_restore_refuses_a_bad_manifest_and_newer_live_data(self):
        _meta, path = _open_meta(self)
        backup_dir = path.parent / "backups"
        ch = BundleClickHouse(backup_dir)
        ch.tables["calls"] = [_call()]
        bundle = Path(hub_service.backup(path, backup_dir, now=TS, clickhouse=ch)["path"])
        manifest = json.loads((bundle / "manifest.json").read_text())
        manifest["meta_sha256"] = "0" * 64
        (bundle / "manifest.json").write_text(json.dumps(manifest))
        with self.assertRaises(hub_service.HubServiceError):
            hub_service.restore(path, bundle, clickhouse=ch)
        self.assertEqual(_generations(path), [1])
        self.assertEqual(ch.tables["calls"], [_call()])

        fresh, fresh_path = _open_meta(self)
        ch = BundleClickHouse(fresh_path.parent / "backups")
        ch.tables["calls"] = [_call()]
        bundle = Path(
            hub_service.backup(fresh_path, fresh_path.parent / "backups", now=TS, clickhouse=ch)[
                "path"
            ]
        )
        with fresh.write() as db:
            db.execute("UPDATE computers SET generation=2, delivered_through=2")
        _stop_meta(fresh)
        with self.assertRaisesRegex(hub_service.RestoreRefusedError, "newer data"):
            hub_service.restore(fresh_path, bundle, clickhouse=ch)
        ch.tables["calls"].append(_call(b"\x44" * 32, generation=2))
        conn = sqlite3.connect(fresh_path)
        try:
            conn.execute("UPDATE computers SET generation=1, delivered_through=1")
            conn.commit()
        finally:
            conn.close()
        with self.assertRaisesRegex(hub_service.RestoreRefusedError, "newer data"):
            hub_service.restore(fresh_path, bundle, clickhouse=ch)
        self.assertEqual(len(ch.tables["calls"]), 2)

        closed, closed_path = _open_meta(self)
        key = bytes.fromhex(_call()["key"])
        with closed.write() as db:
            db.execute("INSERT INTO closed_calls VALUES(?)", (key,))
        ch = BundleClickHouse(closed_path.parent / "backups")
        bundle = Path(
            hub_service.backup(closed_path, closed_path.parent / "backups", now=TS, clickhouse=ch)[
                "path"
            ]
        )
        ch.tables["calls"] = [_call()]
        _stop_meta(closed)
        hub_service.restore(closed_path, bundle, clickhouse=ch)
        self.assertEqual(ch.tables["calls"], [])

    def test_failed_restore_leaves_the_live_store_intact(self):
        _meta, path = _open_meta(self)
        backup_dir = path.parent / "backups"
        ch = BundleClickHouse(backup_dir)
        ch.tables["calls"] = [_call()]
        bundle = Path(hub_service.backup(path, backup_dir, now=TS, clickhouse=ch)["path"])
        conn = sqlite3.connect(path)
        try:
            conn.execute(
                "INSERT INTO receipts VALUES(1,2,?, ?,2,2)",
                (b"\x09" * 16, b"\x02" * 32),
            )
            conn.commit()
        finally:
            conn.close()
        _stop_meta(_meta)
        ch.tables["calls"].append(_call(b"\x33" * 32, generation=2))
        live_calls = [dict(row) for row in ch.tables["calls"]]

        def boom(**_kwargs):
            raise RuntimeError("access.db failed")

        with self.assertRaisesRegex(RuntimeError, "access.db failed"):
            hub_service.restore(path, bundle, discard_newer=True, before_swap=boom, clickhouse=ch)
        self.assertEqual(_generations(path), [1, 2])
        self.assertEqual(ch.tables["calls"], live_calls)
        self.assertFalse(any(name.startswith("calls_restore_") for name in ch.tables))

        ch.fail_restore = True
        with self.assertRaisesRegex(RuntimeError, "restore failed"):
            hub_service.restore(path, bundle, discard_newer=True, clickhouse=ch)
        ch.fail_restore = False
        self.assertEqual(ch.tables["calls"], live_calls)

        with patch.object(hub_service, "_install_staged_db", side_effect=RuntimeError("swap")):
            with self.assertRaisesRegex(RuntimeError, "swap"):
                hub_service.restore(path, bundle, discard_newer=True, clickhouse=ch)
        self.assertEqual(_generations(path), [1, 2])
        self.assertEqual(ch.tables["calls"], live_calls)
        self.assertFalse(any(name.startswith("calls_restore_") for name in ch.tables))

    def test_round_trip_restores_the_backup_and_runs_the_resync_hook(self):
        _meta, path = _open_meta(self)
        access = path.parent / "access.db"
        access.write_bytes(b"tokens")
        backup_dir = path.parent / "backups"
        ch = BundleClickHouse(backup_dir)
        ch.tables["calls"] = [_call()]
        bundle = Path(hub_service.backup(path, backup_dir, now=TS, clickhouse=ch)["path"])
        conn = sqlite3.connect(path)
        try:
            conn.execute("UPDATE computers SET generation=3, delivered_through=3")
            conn.commit()
        finally:
            conn.close()
        _stop_meta(_meta)
        ch.tables["calls"].append(_call(b"\x55" * 32, generation=3, ts=50))
        seen = []

        def hook(**kwargs):
            seen.append(kwargs)
            # The exclusive lock is still held, and calls have not been exchanged yet.
            self.assertEqual(
                [row["key"] for row in ch.tables["calls"]],
                [_call()["key"], _call(b"\x55" * 32, generation=3, ts=50)["key"]],
            )
            conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=0.1)
            try:
                with self.assertRaises(sqlite3.OperationalError):
                    conn.execute("SELECT generation FROM computers").fetchone()
            finally:
                conn.close()

        result = hub_service.restore(
            path, bundle, discard_newer=True, before_swap=hook, now=TS + 5, clickhouse=ch
        )
        self.assertEqual(len(seen), 1)
        self.assertEqual(seen[0]["backup_file"], bundle / "meta.db")
        self.assertGreaterEqual(seen[0]["highest_generation"], 1)
        self.assertFalse(result["closing_enabled"])
        self.assertEqual(result["live_state"], "newer")
        self.assertEqual(_generations(path), [1])
        self.assertEqual(_computer_generation(path), 1)
        self.assertEqual(ch.tables["calls"], [_call()])
        self.assertEqual(access.read_bytes(), b"tokens")
        self.assertTrue(hub_service.enable_closing(path)["closing_enabled"])
        with closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True)) as db:
            self.assertEqual(db.execute("SELECT enabled FROM hub_closing").fetchone()[0], 1)

        err = io.StringIO()
        with redirect_stderr(err):
            with self.assertRaises(SystemExit) as exited:
                cli.main(
                    [
                        "hub",
                        "backup",
                        "--database",
                        str(path),
                        "--backup-dir",
                        str(backup_dir),
                        "--clickhouse-url",
                        "http://127.0.0.1:9",
                    ]
                )
        self.assertNotEqual(exited.exception.code, 0)
        self.assertIn("hub operation failed", err.getvalue())
        self.assertEqual(access.read_bytes(), b"tokens")
