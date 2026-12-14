"""Loopback HTTPS for the hub. Token provisioning belongs to the access layer."""

import hashlib
import io
import ipaddress
import os
import re
import socket
import sqlite3
import threading
import time
from contextlib import closing, contextmanager
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import cast
from urllib.parse import parse_qs, urlsplit

from . import delivery_protocol as wire
from . import hub_prices, hub_scorecard, hub_store, store
from .hub_fields import BEARER_TOKEN, HubError

ROLES = {
    ("POST", "/v1/batches"): "send",
    ("GET", "/v1/delivery/status"): "send",
    ("POST", "/v1/work"): "dispatcher",
    ("GET", "/v1/scorecard"): "dispatcher",
}
CONNECTIONS = 16
WAITING_BATCHES = 8  # The other connections stay free for scorecards and work.
DAILY_CLOSE_INTERVAL = 86400.0
CHECKPOINT_INTERVAL = 1.0
CHECKPOINT_WAL_BYTES = 4 * 1024 * 1024
CHECKPOINT_HARD_WAL_BYTES = 256 * 1024 * 1024
CHECKPOINT_FALLBACK_INTERVAL = 30.0
CHECKPOINT_FALLBACK_TIMEOUT_MS = 250
READ_CACHE_KIB = 16 * 1024
POST_LIMITS = {"/v1/batches": wire.MAX_BATCH, "/v1/work": 1024 * 1024}


@dataclass(frozen=True)
class Grant:
    role: str
    enrollment: str = ""
    machine: str = ""
    generation: int = 0


def _token_hash(token):
    return hashlib.sha256(token.encode("ascii")).digest()


class DeadlineReader(io.RawIOBase):
    """Recalculate the remaining time for each socket read beneath HTTP buffering."""

    def __init__(self, connection, deadline):
        self.connection = connection
        self.deadline = deadline

    def readable(self):
        return True

    def readinto(self, buffer):
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("hub request deadline exceeded")
        self.connection.settimeout(remaining)
        return self.connection.recv_into(buffer)


class Handler(BaseHTTPRequestHandler):
    server: "Server"

    def __init__(self, request, client_address, server, *, deadline=None):
        self.deadline = (
            deadline if deadline is not None else time.monotonic() + server.request_timeout
        )
        self.unread_body = 0
        super().__init__(request, client_address, server)

    def setup(self):
        super().setup()
        self.rfile.close()
        self.rfile = io.BufferedReader(DeadlineReader(self.connection, self.deadline))

    def log_message(self, format, *args):
        pass

    def send_error(self, code, message=None, explain=None):
        self.reply(400, {"error": "bad_request"})

    def reply(self, status, payload):
        body = wire.encode(payload)
        self.close_connection = True
        timeout = self.server.request_timeout
        if self.unread_body:
            timeout = self.deadline - time.monotonic()
            if timeout <= 0:
                raise TimeoutError("hub request deadline exceeded")
        self.connection.settimeout(timeout)
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def _discard_body(self):
        # Drain only validated, unread bytes so closing cannot reset a completed reply.
        if not self.unread_body:
            return
        buffer = memoryview(bytearray(16 * 1024))
        while self.unread_body and time.monotonic() < self.deadline:
            count = self.rfile.readinto(buffer[: self.unread_body])
            if not count:
                break
            self.unread_body -= count

    def _header(self, name):
        values = self.headers.get_all(name, [])
        return values[0] if len(values) == 1 else ""

    def _length(self, limit):
        if self.headers.get_all("Transfer-Encoding") or "Content-Length" not in self.headers:
            raise HubError(411, "length_required")
        text = self._header("Content-Length")
        coding = self._header("Content-Encoding")
        if (
            not re.fullmatch(r"[0-9]+", text)
            or self._header("Content-Type").lower() != "application/json"
            or ("Content-Encoding" in self.headers and coding.lower() != "identity")
        ):
            raise HubError(400, "bad_request")
        digits = text.lstrip("0") or "0"
        if len(digits) > len(str(limit)) or int(digits) > limit:
            raise HubError(413, "too_large")
        return int(digits)

    def _grant(self, role):
        auth = self._header("Authorization")
        match = re.fullmatch(r"Bearer (" + BEARER_TOKEN + ")", auth)
        grant = self.server.grants.get(_token_hash(match[1])) if match else None
        if grant is None:
            raise HubError(401, "unauthorized")
        if grant.role != role:
            raise HubError(403, "forbidden")
        return grant

    @contextmanager
    def _batch_turn(self):
        """Handle one batch at a time. Others wait with their bodies unread."""
        if not self.server.waiting_batches.acquire(blocking=False):
            raise HubError(503, "unavailable")
        try:
            # Keep half the deadline for the body, so waiting never looks like a bad request.
            patience = self.deadline - self.server.request_timeout / 2 - time.monotonic()
            if not self.server.batch_turn.acquire(timeout=max(0, patience)):
                raise HubError(503, "unavailable")
            try:
                yield
            finally:
                self.server.batch_turn.release()
        finally:
            self.server.waiting_batches.release()

    def _post(self, path, length, grant):
        self.server.before_write()
        try:
            if path == "/v1/batches":
                with self._batch_turn():
                    return self._accept(path, length, grant)
            return self._accept(path, length, grant)
        finally:
            self.server.note_write()

    def _accept(self, path, length, grant):
        if path == "/v1/batches":
            digest = self._header("X-Erg-Batch-SHA256")
            sent_at = self._header("X-Erg-Sent-At")
            version = self._header("X-Erg-Version")
            if not (
                wire.HEX.fullmatch(digest)
                and re.fullmatch(r"-?[0-9]{1,19}", sent_at)
                and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9.+_-]{0,63}", version)
            ):
                raise HubError(400, "bad_request")
        self.unread_body = 0
        raw = self.rfile.read(length)
        if len(raw) != length or time.monotonic() > self.deadline:
            raise HubError(400, "bad_request")
        if path == "/v1/work":
            work = wire.decode(raw)
            if not isinstance(work, dict) or work.keys() != {"records"}:
                raise HubError(400, "bad_request")
            return 200, hub_store.accept_work(self.server.writer, work["records"])
        try:
            receipt = hub_store.accept_batch(
                self.server.writer,
                raw,
                digest,
                enrollment=grant.enrollment,
                machine=grant.machine,
                generation=grant.generation,
                card=self.server.card,
            )
        except TypeError:
            # The shared validator expects hashable item kinds.
            raise HubError(400, "bad_request") from None
        return 202, receipt

    def _get(self, path, query, grant):
        with self.server.readonly() as db:
            if path == "/v1/delivery/status":
                row = db.execute(
                    "SELECT delivered_through FROM computers WHERE machine=? AND generation=?",
                    (grant.machine, grant.generation),
                ).fetchone()
                return 200, dict(
                    destination_generation=str(grant.generation),
                    delivered_through=row[0] if row else 0,
                )
            params = parse_qs(query, strict_parsing=True, keep_blank_values=True, max_num_fields=2)
            if params.keys() != {"from", "to"} or any(
                len(values) != 1 or not re.fullmatch(r"-?[0-9]{1,19}", values[0])
                for values in params.values()
            ):
                raise HubError(400, "bad_request")
            return 200, hub_scorecard.scorecard(
                db, int(params["from"][0]), int(params["to"][0]), self.server.card
            )

    def _dispatch(self, method):
        try:
            if time.monotonic() > self.deadline:
                raise HubError(400, "bad_request")
            target = urlsplit(self.path)
            path = target.path
            if target.scheme or target.netloc or target.fragment:
                raise HubError(400, "bad_request")
            if method == "GET" and path == "/healthz" and not target.query:
                response = 200, self.server.status()
            else:
                role = ROLES.get((method, path))
                if role is None:
                    raise HubError(404, "bad_request")
                length = self._length(POST_LIMITS[path]) if method == "POST" else None
                self.unread_body = length or 0
                grant = self._grant(role)
                if method == "POST" or path == "/v1/delivery/status":
                    if target.query:
                        raise HubError(400, "bad_request")
                response = (
                    self._get(path, target.query, grant)
                    if length is None
                    else self._post(path, length, grant)
                )
        except HubError as error:
            response = error.status, {"error": error.code}
        except sqlite3.Error:
            response = 503, {"error": "unavailable"}
        except (TimeoutError, socket.timeout, ValueError):
            response = 400, {"error": "bad_request"}
        try:
            self.reply(*response)
            self._discard_body()
        except OSError:
            self.close_connection = True

    def do_GET(self):
        self._dispatch("GET")

    def do_POST(self):
        self._dispatch("POST")


class Server(ThreadingHTTPServer):
    daemon_threads = True
    request_timeout = 10.0
    request_queue_size = 128  # Connections beyond our places wait here.
    close_interval = DAILY_CLOSE_INTERVAL

    def __init__(self, address, database, context, grants):
        ip = ipaddress.ip_address(address[0])
        if not ip.is_loopback:
            raise ValueError("hub requires a numeric loopback address")
        if ip.version == 6:
            self.address_family = socket.AF_INET6
        self.database = database
        self.context = context
        self.grants = {_token_hash(token): grant for token, grant in grants.items()}
        self.slots = threading.BoundedSemaphore(CONNECTIONS)
        self.waiting_batches = threading.BoundedSemaphore(WAITING_BATCHES)
        self.batch_turn = threading.Lock()
        self._closing_lock = threading.Lock()
        self._closing_stop = threading.Event()
        self._closing_thread = None
        self._checkpoint_lock = threading.Lock()
        self._checkpoint_stop = threading.Event()
        self._checkpoint_thread = None
        self._checkpoint_started = False
        self._write_seq = 1
        self._checkpointed_seq = 0
        self._last_checkpoint_at = None
        self._last_checkpoint_attempt_at = None
        self._last_fallback_at = -CHECKPOINT_FALLBACK_INTERVAL
        self._readers_lock = threading.Lock()
        self._readers = []
        self._closed = False
        self.start_wall = time.time()
        self.start_monotonic = time.monotonic()
        self.card = hub_prices.load()
        hub_store.initialize(database, self.card)
        super().__init__(address, Handler)
        # Keep the single writer open with autocheckpoint off; a background connection runs
        # non-blocking PASSIVE checkpoints so write commits never stall behind WAL flushes.
        self.writer = hub_store.connect(database)
        self.writer.execute("PRAGMA wal_autocheckpoint=0")

    @contextmanager
    def readonly(self):
        with self._readers_lock:
            db = self._readers.pop() if self._readers else None
        if db is None:
            db = store.open_readonly(str(self.database), check_same_thread=False)
            db.execute(f"PRAGMA cache_size=-{READ_CACHE_KIB}")
        broken = False
        try:
            yield db
        except sqlite3.Error:
            broken = True
            raise
        finally:
            if db.in_transaction:
                try:
                    db.rollback()
                except sqlite3.Error:
                    broken = True
            with self._readers_lock:
                keep = not broken and not self._closed
                if keep:
                    self._readers.append(db)
            if not keep:
                db.close()

    def _wal_path(self):
        return Path(os.path.realpath(self.database) + "-wal")

    def _wal_bytes(self):
        try:
            return self._wal_path().stat().st_size
        except OSError:
            return 0

    def status(self):
        with self._checkpoint_lock:
            last_checkpoint_at = self._last_checkpoint_at
            last_checkpoint_attempt_at = self._last_checkpoint_attempt_at
        return {
            "status": "ok",
            "wal_bytes": self._wal_bytes(),
            "last_checkpoint_at": last_checkpoint_at,
            "last_checkpoint_attempt_at": last_checkpoint_attempt_at,
        }

    def _record_checkpoint(self, result, *, seq=None, truncated=False):
        busy = bool(result.get("busy") or result.get("state") == "busy")
        frames = result.get("frames", 0)
        done = result.get("checkpointed", 0)
        completed = not busy and (truncated or (frames > 0 and done == frames))
        with self._checkpoint_lock:
            self._last_checkpoint_attempt_at = time.time()
            if completed:
                self._last_checkpoint_at = self._last_checkpoint_attempt_at
                if seq is not None:
                    self._checkpointed_seq = seq
            elif seq is not None and not busy and frames == 0:
                self._checkpointed_seq = seq

    def _start_checkpoint_worker(self):
        with self._checkpoint_lock:
            if self._checkpoint_stop.is_set():
                return
            if self._checkpoint_thread is not None and self._checkpoint_thread.is_alive():
                return
            thread = threading.Thread(target=self._checkpoint_loop, daemon=True)
            self._checkpoint_thread = thread
            self._checkpoint_started = True
            thread.start()

    def note_write(self):
        with self._checkpoint_lock:
            self._write_seq += 1

    def before_write(self):
        if self._checkpoint_started and not self._checkpoint_stop.is_set():
            thread = self._checkpoint_thread
            if thread is None or not thread.is_alive():
                self._start_checkpoint_worker()
        if self._wal_bytes() < CHECKPOINT_HARD_WAL_BYTES:
            return
        run_fallback = False
        now = time.monotonic()
        with self._checkpoint_lock:
            if now - self._last_fallback_at >= CHECKPOINT_FALLBACK_INTERVAL:
                self._last_fallback_at = now
                seq = self._write_seq
                run_fallback = True
        if run_fallback:
            try:
                result = hub_store.bounded_checkpoint(
                    self.database, timeout_ms=CHECKPOINT_FALLBACK_TIMEOUT_MS
                )
            except sqlite3.Error:
                pass
            else:
                self._record_checkpoint(result, seq=seq, truncated=True)
        if self._wal_bytes() >= CHECKPOINT_HARD_WAL_BYTES:
            raise HubError(503, "unavailable")

    def _checkpoint_loop(self):
        target = os.path.realpath(self.database)
        try:
            with closing(sqlite3.connect(target, timeout=30)) as db:
                while not self._checkpoint_stop.wait(CHECKPOINT_INTERVAL):
                    try:
                        with self._checkpoint_lock:
                            seq = self._write_seq
                            dirty = seq != self._checkpointed_seq
                        if dirty and self._wal_bytes() >= CHECKPOINT_WAL_BYTES:
                            self._record_checkpoint(store.passive_checkpoint(db), seq=seq)
                    except (sqlite3.Error, OSError):
                        pass
        except (sqlite3.Error, OSError):
            pass

    def close_expired(self, now):
        """Settle old groups at the price card this process loaded at start.

        The group scan reads its own snapshot. This writer stays behind the write lock.
        """
        with self._closing_lock:
            self.before_write()
            try:
                return hub_store.close_expired(self.writer, now, self.card)
            finally:
                self.note_write()

    def run_daily_closing(self):
        """Run one clock-checked daily closing pass, skipping if one is already running."""
        if not self._closing_lock.acquire(blocking=False):
            return dict(ran=False, closed=0, skip_reason="already_running")
        try:
            self.before_write()
            try:
                return hub_store.run_daily_closing(
                    self.writer,
                    now=time.time(),
                    monotonic=time.monotonic(),
                    start_wall=self.start_wall,
                    start_monotonic=self.start_monotonic,
                    card=self.card,
                    stop=self._closing_stop,
                )
            finally:
                self.note_write()
        finally:
            self._closing_lock.release()

    def _closing_loop(self):
        while not self._closing_stop.wait(self.close_interval):
            try:
                self.run_daily_closing()
            except (HubError, sqlite3.Error, OSError):
                pass

    def _stop_background(self, stop_attr, thread_attr):
        stop = getattr(self, stop_attr, None)
        if stop is not None:
            stop.set()
        thread = getattr(self, thread_attr, None)
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join()

    def serve_forever(self, poll_interval=0.5):
        closing_thread = threading.Thread(target=self._closing_loop, daemon=True)
        self._closing_thread = closing_thread
        closing_thread.start()
        self._start_checkpoint_worker()
        try:
            super().serve_forever(poll_interval=poll_interval)
        finally:
            self._stop_background("_closing_stop", "_closing_thread")
            self._stop_background("_checkpoint_stop", "_checkpoint_thread")

    def shutdown(self):
        for attr in ("_closing_stop", "_checkpoint_stop"):
            stop = getattr(self, attr, None)
            if stop is not None:
                stop.set()
        super().shutdown()
        self._stop_background("_closing_stop", "_closing_thread")
        self._stop_background("_checkpoint_stop", "_checkpoint_thread")

    def server_close(self):
        self._stop_background("_closing_stop", "_closing_thread")
        self._stop_background("_checkpoint_stop", "_checkpoint_thread")
        super().server_close()
        readers_lock = getattr(self, "_readers_lock", None)
        if readers_lock is not None:
            with readers_lock:
                self._closed = True
                readers = list(self._readers)
                self._readers.clear()
            for db in readers:
                db.close()
        writer = getattr(self, "writer", None)
        if writer is not None:
            hub_store.close(writer)

    def process_request(self, request, client_address):
        self.slots.acquire()  # Every place is freed within its request deadline.
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request, client_address):
        request = cast(socket.socket, request)
        deadline = time.monotonic() + self.request_timeout
        try:
            request.settimeout(self.request_timeout)
            with self.context.wrap_socket(request, server_side=True) as secure:
                try:
                    Handler(secure, client_address, self, deadline=deadline)
                except Exception:
                    self.handle_error(secure, client_address)
                finally:
                    self.shutdown_request(secure)
        except OSError:
            self.shutdown_request(request)
        finally:
            self.slots.release()

    def handle_error(self, request, client_address):
        # BaseServer's default traceback can include request data.
        pass
