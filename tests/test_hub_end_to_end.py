import io
import json
import os
import socket
import sqlite3
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeoutError
from contextlib import ExitStack, closing, redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from test_hub_store import TS, call, job

from erg import (
    cli,
    delivery_client,
    delivery_protocol,
    hub_fields,
    hub_http,
    hub_hybrid,
    hub_send,
    hub_store,
    store,
    unified,
)


class HubServerCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        temp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temp.cleanup)
        cls.cert = Path(temp.name) / "cert.pem"
        cls.key = Path(temp.name) / "key.pem"
        config = Path(temp.name) / "openssl.cnf"
        config.write_text(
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
                str(config),
                "-keyout",
                str(cls.key),
                "-out",
                str(cls.cert),
            ],
            check=True,
            capture_output=True,
        )

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.hub = self.root / "hub.db"
        self.ledger = self.root / "ledger.db"
        self.state = self.root / "send.db"
        self.machine = hub_fields.new_machine_id()
        self.enrollment = hub_fields.new_machine_id()
        self.send_token = os.urandom(32).hex()
        self.dispatcher_token = os.urandom(32).hex()
        self.local_machine = "invented-local-computer"
        guard = patch.object(
            hub_store.shutil, "disk_usage", return_value=type("Disk", (), {"free": 9_000_000_000})()
        )
        guard.start()
        self.addCleanup(guard.stop)
        rates = self.root / "prices.json"
        rates.write_text('{"entries":[]}')
        price_env = patch.dict(os.environ, ERG_PRICE_LEDGER=str(rates))
        price_env.start()
        self.addCleanup(price_env.stop)
        with closing(store.connect(str(self.ledger))):
            pass
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(self.cert, self.key)
        self.server = hub_http.Server(
            ("127.0.0.1", 0),
            self.hub,
            context,
            {
                self.send_token: hub_http.Grant("send", self.enrollment, self.machine, 1),
                self.dispatcher_token: hub_http.Grant("dispatcher"),
            },
        )
        self.addCleanup(self.server.server_close)
        worker = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.01})
        worker.start()
        self.addCleanup(worker.join)
        self.addCleanup(self.server.shutdown)
        self.origin = "https://127.0.0.1:" + str(self.server.server_port)
        self.config = self.root / "sender.json"
        self.config.touch(mode=0o600)
        self.config.write_text(
            json.dumps(
                dict(
                    origin=self.origin,
                    ca_file=str(self.cert),
                    token=self.send_token,
                    enrollment_id=self.enrollment,
                    installation_id=self.machine,
                    destination_generation="1",
                    local_machine=self.local_machine,
                    ledger=str(self.ledger),
                    state=str(self.state),
                )
            )
        )
        self.dispatcher = delivery_client.HTTPS(
            self.origin,
            lambda: self.dispatcher_token,
            context=ssl.create_default_context(cafile=str(self.cert)),
        )

    def send(self):
        return hub_send.send(self.config)

    def append(self, *events, machine=None):
        with closing(store.connect(str(self.ledger))) as db, db:
            unified.record(db, machine or self.local_machine, events)

    def work(self):
        self.dispatcher.request(
            "/v1/work", data=delivery_protocol.encode({"records": [job()]}), expected=200
        )

    def score(self):
        return self.dispatcher.request(f"/v1/scorecard?from={TS}&to={TS + 1}")["rows"][0]

    def positions(self):
        with closing(store.open_readonly(str(self.state))) as db:
            return db.execute(
                "SELECT observed_through,delivered_through,pending FROM hub_sender"
            ).fetchone()

    def receipt_count(self):
        with closing(store.open_readonly(str(self.hub))) as db:
            return db.execute("SELECT count(*) FROM receipts").fetchone()[0]

    def connect(self):
        address = ("127.0.0.1", self.server.server_port)
        context = ssl.create_default_context(cafile=str(self.cert))
        with socket.create_connection(address, timeout=3) as conn:
            return context.wrap_socket(conn, server_hostname=address[0])

    def raw_post(self, raw):
        with self.connect() as tls, tls.makefile("rb") as stream:
            tls.sendall(raw)
            return stream.readline()

    def healthz(self, port=None):
        context = ssl.create_default_context(cafile=str(self.cert))
        with socket.create_connection(
            ("127.0.0.1", port or self.server.server_port), timeout=3
        ) as conn:
            with context.wrap_socket(conn, server_hostname="127.0.0.1") as tls:
                tls.sendall(b"GET /healthz HTTP/1.0\r\nHost: 127.0.0.1\r\n\r\n")
                with tls.makefile("rb") as stream:
                    _, body = stream.read().split(b"\r\n\r\n", 1)
        return json.loads(body)

    def edit_config(self, **changes):
        config = json.loads(self.config.read_text())
        self.config.write_text(json.dumps(dict(config, **changes)))

    def wire_batch(self, items):
        return delivery_protocol.batch(
            dict(
                enrollment_id=self.enrollment,
                installation_id=self.machine,
                destination_generation="1",
            ),
            items,
        )

    def send_raw(self, raw):
        client = delivery_client.HTTPS(
            self.origin,
            lambda: self.send_token,
            context=ssl.create_default_context(cafile=str(self.cert)),
        )
        return client.submit(raw, delivery_protocol.digest(raw), sent_at=TS, version="fixture")


class HubAdmissionTest(HubServerCase):
    def test_waiting_senders_leave_room_for_the_scorecard(self):
        self.append(call())
        self.work()
        head = (
            "POST /v1/batches HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\n"
            f"Authorization: Bearer {self.send_token}\r\nContent-Length: 9\r\n"
            f"X-Erg-Batch-SHA256: {'0' * 64}\r\nX-Erg-Sent-At: 1\r\nX-Erg-Version: 1\r\n\r\n"
        ).encode()
        with ExitStack() as sockets:
            for _ in range(hub_http.WAITING_BATCHES):
                sockets.enter_context(self.connect()).sendall(head)
            limit = time.monotonic() + 5
            while self.server.waiting_batches._value and time.monotonic() < limit:
                time.sleep(0.01)
            with self.assertRaises(delivery_client.DeliveryError) as raised:
                self.send()
            self.assertEqual((raised.exception.code, raised.exception.reason), (503, "unavailable"))
            result = self.dispatcher.request(f"/v1/scorecard?from={TS}&to={TS + 1}")
            self.assertEqual(result["rows"][0]["jobs"], 1)
        limit = time.monotonic() + 5
        while self.server.waiting_batches._value < hub_http.WAITING_BATCHES:
            self.assertLess(time.monotonic(), limit, "a lost sender kept its place")
            time.sleep(0.01)
        self.send()
        self.assertEqual(self.receipt_count(), 1)

    def test_batch_that_waits_too_long_gets_unavailable_and_succeeds_later(self):
        self.append(call())
        self.server.request_timeout = 1.0
        with self.server.batch_turn:
            with self.assertRaises(delivery_client.DeliveryError) as raised:
                self.send()
        self.assertEqual((raised.exception.code, raised.exception.reason), (503, "unavailable"))
        self.assertEqual(self.receipt_count(), 0)
        self.send()
        self.assertEqual(self.receipt_count(), 1)

    def test_small_batches_do_not_checkpoint_the_ledger(self):
        self.append(call())
        self.send()
        wal = Path(str(self.hub) + "-wal")
        self.assertGreater(wal.stat().st_size, 0)
        self.server.shutdown()
        self.server.server_close()
        self.assertFalse(wal.exists() and wal.stat().st_size)

    def test_background_checkpoint_and_reused_readonly_connections(self):
        self.assertEqual(self.server.writer.execute("PRAGMA wal_autocheckpoint").fetchone()[0], 0)
        self.append(call())
        self.send()
        self.work()
        self.assertEqual(self.score()["calls"], 1)
        self.assertEqual(len(self.server._readers), 1)
        self.assertFalse(self.server._readers[0].in_transaction)
        self.assertEqual(
            self.server._readers[0].execute("PRAGMA cache_size").fetchone()[0],
            -hub_http.READ_CACHE_KIB,
        )
        checkpointed = threading.Event()
        real_checkpoint = store.passive_checkpoint

        def record_checkpoint(db):
            result = real_checkpoint(db)
            checkpointed.set()
            return result

        with patch.object(hub_http, "CHECKPOINT_WAL_BYTES", 1), patch.object(
            store, "passive_checkpoint", side_effect=record_checkpoint
        ):
            self.assertTrue(checkpointed.wait(timeout=3))
        self.server.shutdown()
        self.server.server_close()
        self.assertEqual(self.server._readers, [])

    def test_symlinked_database_checkpoints_target_wal_and_reports_status(self):
        target_dir = self.root / "real"
        target_dir.mkdir()
        target = target_dir / "target.db"
        alias = self.root / "alias.db"
        alias.symlink_to(target)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(self.cert, self.key)
        server = hub_http.Server(
            ("127.0.0.1", 0),
            alias,
            context,
            {self.dispatcher_token: hub_http.Grant("dispatcher")},
        )
        self.addCleanup(server.server_close)
        worker = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        worker.start()
        self.addCleanup(worker.join)
        self.addCleanup(server.shutdown)
        client = delivery_client.HTTPS(
            "https://127.0.0.1:" + str(server.server_port),
            lambda: self.dispatcher_token,
            context=ssl.create_default_context(cafile=str(self.cert)),
        )
        with patch.object(hub_http, "CHECKPOINT_INTERVAL", 0.05), patch.object(
            hub_http, "CHECKPOINT_WAL_BYTES", 1
        ):
            client.request(
                "/v1/work", data=delivery_protocol.encode({"records": [job()]}), expected=200
            )
            self.assertFalse(Path(str(alias) + "-wal").exists())
            self.assertTrue(Path(str(target) + "-wal").is_file())
            deadline = time.monotonic() + 3
            status = self.healthz(server.server_port)
            while status["last_checkpoint_at"] is None and time.monotonic() < deadline:
                time.sleep(0.05)
                status = self.healthz(server.server_port)
        self.assertEqual(status["status"], "ok")
        self.assertGreater(status["wal_bytes"], 0)
        self.assertIsNotNone(status["last_checkpoint_at"])

    def test_dead_checkpoint_worker_restarts_on_write_and_runs_bounded_fallback(self):
        self.append(call("x:seed-wal"))
        self.send()
        dead = threading.Thread(target=lambda: None)
        dead.start()
        dead.join()
        self.server._checkpoint_thread = dead
        seen_before_accept = []
        real_accept = hub_store.accept_batch

        def record_wal_before_accept(*args, **kwargs):
            seen_before_accept.append(self.server._wal_bytes())
            return real_accept(*args, **kwargs)

        self.append(call("x:after-dead"))
        with patch.object(hub_http, "CHECKPOINT_HARD_WAL_BYTES", 1), patch.object(
            hub_store, "accept_batch", side_effect=record_wal_before_accept
        ):
            self.send()
        self.assertIsNot(self.server._checkpoint_thread, dead)
        self.assertTrue(self.server._checkpoint_thread.is_alive())
        self.assertEqual(seen_before_accept, [0])
        self.assertIsNotNone(self.healthz()["last_checkpoint_at"])

    def test_pinned_reader_bounds_and_rate_limits_fallback_until_released(self):
        with closing(store.open_readonly(str(self.hub))) as reader:
            reader.execute("BEGIN")
            reader.execute("SELECT count(*) FROM sqlite_master").fetchone()
            self.append(call("x:pinned-1"))
            self.send()
            self.assertEqual(self.receipt_count(), 1)
            with patch.object(hub_http, "CHECKPOINT_HARD_WAL_BYTES", 1), patch.object(
                hub_http, "CHECKPOINT_FALLBACK_INTERVAL", 60.0
            ), patch.object(hub_http, "CHECKPOINT_FALLBACK_TIMEOUT_MS", 20):
                with patch.object(
                    hub_store, "bounded_checkpoint", wraps=hub_store.bounded_checkpoint
                ) as fallback:
                    self.append(call("x:pinned-2"))
                    with self.assertRaises(delivery_client.DeliveryError) as raised:
                        self.send()
                    self.assertEqual(
                        (raised.exception.code, raised.exception.reason), (503, "unavailable")
                    )
                    self.assertEqual(fallback.call_count, 1)
                    self.assertEqual(self.receipt_count(), 1)
                    pinned_status = self.healthz()
                    self.assertGreater(pinned_status["wal_bytes"], 0)
                    self.assertIsNone(pinned_status["last_checkpoint_at"])
                    self.assertIsNotNone(pinned_status["last_checkpoint_attempt_at"])
                    with self.assertRaises(delivery_client.DeliveryError) as work_err:
                        self.work()
                    self.assertEqual(
                        (work_err.exception.code, work_err.exception.reason), (503, "unavailable")
                    )
                    self.assertEqual(fallback.call_count, 1)
                    self.assertEqual(self.receipt_count(), 1)
            reader.rollback()
        with self.server._checkpoint_lock:
            self.server._last_fallback_at = -hub_http.CHECKPOINT_FALLBACK_INTERVAL
        seen_before_accept = []
        real_accept = hub_store.accept_batch

        def record_wal_before_accept(*args, **kwargs):
            seen_before_accept.append(self.server._wal_bytes())
            return real_accept(*args, **kwargs)

        with patch.object(hub_http, "CHECKPOINT_HARD_WAL_BYTES", 1), patch.object(
            hub_store, "accept_batch", side_effect=record_wal_before_accept
        ):
            self.send()
        self.assertEqual(self.receipt_count(), 2)
        self.assertEqual(seen_before_accept, [0])
        self.assertIsNotNone(self.healthz()["last_checkpoint_at"])

    def test_partial_passive_checkpoint_does_not_advance_last_checkpoint_at(self):
        self.append(call("x:b1"))
        self.send()
        with closing(store.open_readonly(str(self.hub))) as reader:
            reader.execute("BEGIN")
            self.assertEqual(reader.execute("SELECT count(*) FROM calls").fetchone()[0], 1)
            self.append(call("x:b2"))
            self.send()
            with closing(sqlite3.connect(os.path.realpath(self.hub), timeout=30)) as ckpt:
                partial = store.passive_checkpoint(ckpt)
            self.assertLess(partial["checkpointed"], partial["frames"])
            self.server._record_checkpoint(partial, seq=2)
            status = self.healthz()
            self.assertIsNone(status["last_checkpoint_at"])
            self.assertIsNotNone(status["last_checkpoint_attempt_at"])
            reader.rollback()
        with closing(sqlite3.connect(os.path.realpath(self.hub), timeout=30)) as ckpt:
            complete = store.passive_checkpoint(ckpt)
        self.assertEqual(complete["checkpointed"], complete["frames"])
        self.server._record_checkpoint(complete, seq=2)
        self.assertIsNotNone(self.healthz()["last_checkpoint_at"])

    def test_healthz_names_the_sqlite_store_and_keeps_wal_fields(self):
        status = self.healthz()
        self.assertEqual(status["status"], "ok")
        self.assertEqual(status["store"], "sqlite")
        self.assertIn("wal_bytes", status)
        self.assertIn("last_checkpoint_at", status)
        self.assertIn("last_checkpoint_attempt_at", status)
        self.assertNotIn("clickhouse", status)

    def test_healthz_passes_hybrid_health_through_without_its_own_client(self):
        class Backend:
            def initialize(self, card):
                return None

            def health(self):
                return {
                    "status": "degraded",
                    "backend": "clickhouse-hybrid",
                    "store": "hybrid",
                    "clickhouse": {"reachable": False, "active_parts": None},
                    "pending_batches": 2,
                    "failed_pending_batches": 1,
                }

            def close(self):
                return None

        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(self.cert, self.key)
        server = hub_http.Server(
            ("127.0.0.1", 0),
            self.root / "unused-hybrid.db",
            context,
            {},
            backend=Backend(),
        )
        self.addCleanup(server.server_close)
        status = server.status()
        self.assertEqual(status["store"], "hybrid")
        self.assertEqual(status["clickhouse"], {"reachable": False, "active_parts": None})
        self.assertEqual(status["pending_batches"], 2)
        self.assertEqual(status["failed_pending_batches"], 1)
        self.assertEqual(status["status"], "degraded")
        self.assertNotIn("wal_bytes", status)
        self.assertFalse((self.root / "unused-hybrid.db").exists())

    def test_closing_writes_mark_wal_dirty_for_checkpoint(self):
        with self.server._checkpoint_lock:
            self.server._checkpointed_seq = self.server._write_seq
            before_seq = self.server._write_seq
        self.server.run_daily_closing()
        with self.server._checkpoint_lock:
            self.assertGreater(self.server._write_seq, before_seq)


class HubWireTest(HubServerCase):
    def test_machine_in_record_must_match_token(self):
        items = []
        for sequence, machine in enumerate((self.machine, hub_fields.new_machine_id()), 1):
            event = call(f"x:fixture-{sequence}")
            identity, local, kind, ts, payload, digest = unified.normalize(
                self.local_machine, event
            )
            row = dict(
                event_id=identity,
                machine=local,
                kind=kind,
                ts=ts,
                payload=payload,
                content_hash=digest,
                seq=sequence,
            )
            items.extend(
                delivery_protocol.record_items(
                    hub_fields.reduce_observation(row, machine), sequence
                )
            )
        with self.assertRaises(delivery_client.DeliveryError) as raised:
            self.send_raw(self.wire_batch(items))
        self.assertEqual((raised.exception.code, raised.exception.reason), (403, "forbidden"))
        self.assertEqual(self.receipt_count(), 0)
        with closing(store.open_readonly(str(self.hub))) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM calls").fetchone()[0], 0)

    def test_chunked_request_refused(self):
        prefix = b"POST /v1/batches HTTP/1.1\r\nHost: 127.0.0.1\r\n"
        self.assertIn(b" 411 ", self.raw_post(prefix + b"Transfer-Encoding: chunked\r\n\r\n"))
        payload = dict(
            record_id="invented",
            record_revision=1,
            record_kind="usage_evidence",
            body={"extra": "X" * delivery_protocol.CHUNK_BYTES},
        )
        with self.assertRaises(delivery_client.DeliveryError) as raised:
            self.send_raw(self.wire_batch(delivery_protocol.record_items(payload, 1)))
        self.assertEqual(
            (raised.exception.code, raised.exception.reason), (422, "unsupported_record")
        )
        self.assertEqual(self.receipt_count(), 0)

    def test_422_moves_neither_position(self):
        self.append(call())
        with patch.object(
            hub_store, "accept_batch", side_effect=hub_fields.HubError(422, "unsupported_record")
        ):
            with self.assertRaises(delivery_client.DeliveryError) as raised:
                self.send()
        self.assertEqual(raised.exception.reason, "unsupported_record")
        observed, delivered, saved = self.positions()
        self.assertEqual((observed, delivered, self.receipt_count()), (0, 0, 0))
        self.assertIsInstance(saved, bytes)
        with patch.object(hub_store, "accept_batch", wraps=hub_store.accept_batch) as received:
            self.send()
            self.assertEqual(received.call_args.args[1], saved)
        self.assertEqual(self.positions(), (1, 1, None))

    def test_skipped_records_leave_no_delivery_gap(self):
        self.append(call(), machine="invented-foreign-computer")
        self.send()
        self.assertEqual(self.positions(), (1, 0, None))
        self.assertEqual(self.receipt_count(), 0)
        self.append(
            call(), dict(call("x:skip"), session="invented-folder"), call("x:second", out=2)
        )
        self.send()
        self.assertEqual(self.positions(), (4, 2, None))
        self.work()
        self.assertEqual((self.score()["calls"], self.score()["out"]), (2, 12))

    def test_lost_receipt(self):
        self.append(call())
        original = hub_http.Handler.reply

        def drop(handler, status, payload):
            if status == 202:
                handler.close_connection = True
                return
            return original(handler, status, payload)

        with patch.object(hub_http.Handler, "reply", drop):
            with self.assertRaises(delivery_client.DeliveryError):
                self.send()
        observed, delivered, saved = self.positions()
        self.assertEqual((observed, delivered, self.receipt_count()), (0, 0, 1))
        self.assertIsInstance(saved, bytes)
        self.send()
        self.assertEqual((self.positions(), self.receipt_count()), ((1, 1, None), 1))
        self.work()
        self.assertEqual(
            self.score(),
            dict(
                agent="codex",
                model="other",
                jobs=1,
                finished=1,
                first_reviewed=0,
                passed_first=0,
                rework_jobs=0,
                rework_rounds=0,
                seconds=10,
                jobs_without_usage=0,
                calls=1,
                fresh_in=2,
                cache_read=0,
                cache_write=0,
                out=10,
                unknown_token_calls=0,
                other_model_calls=1,
                other_model_jobs=1,
                unpriced_calls=1,
                known_cost_low_usd=None,
                known_cost_high_usd=None,
                cost_low_usd=None,
                cost_high_usd=None,
            ),
        )

    def test_cli_uses_private_config_and_never_prints_token(self):
        self.append(call())
        self.config.chmod(0o644)
        text = io.StringIO()
        with redirect_stdout(text), redirect_stderr(text):
            with self.assertRaises(SystemExit):
                cli.main(["hub", "send", "--config", str(self.config)])
        self.assertEqual(self.receipt_count(), 0)
        self.assertNotIn(self.send_token, text.getvalue())
        self.config.chmod(0o600)
        with redirect_stdout(text):
            cli.main(["hub", "send", "--config", str(self.config)])
        self.assertEqual(self.positions(), (1, 1, None))
        self.assertNotIn(self.send_token, text.getvalue())

    def test_resync_required_preserves_pending_batch(self):
        self.append(call())
        config = json.loads(self.config.read_text())
        config["destination_generation"] = "2"
        self.config.write_text(json.dumps(config))
        with self.assertRaises(delivery_client.DeliveryError) as raised:
            self.send()
        self.assertEqual((raised.exception.code, raised.exception.reason), (409, "resync_required"))
        observed, delivered, pending = self.positions()
        self.assertEqual((observed, delivered, self.receipt_count()), (0, 0, 0))
        with self.assertRaises(delivery_client.DeliveryError):
            self.send()
        self.assertEqual(self.positions(), (0, 0, pending))

    def test_oversized_work_is_refused_before_auth_or_body(self):
        reply = self.raw_post(
            b"POST /v1/work HTTP/1.1\r\nHost: 127.0.0.1\r\n"
            b"Content-Type: application/json\r\nContent-Length: 1048577\r\n\r\n"
        )
        self.assertIn(b" 413 ", reply)

    def test_roles_and_sender_status(self):
        sender = delivery_client.HTTPS(
            self.origin,
            lambda: self.send_token,
            context=ssl.create_default_context(cafile=str(self.cert)),
        )
        self.assertEqual(
            sender.request("/v1/delivery/status"),
            dict(destination_generation="1", delivered_through=0),
        )
        with self.assertRaises(delivery_client.DeliveryError) as raised:
            sender.request(f"/v1/scorecard?from={TS}&to={TS + 1}")
        self.assertEqual((raised.exception.code, raised.exception.reason), (403, "forbidden"))
        self.append(call())
        self.send()
        self.assertEqual(sender.request("/v1/delivery/status")["delivered_through"], 1)

    def test_non_loopback_is_refused_before_connect_or_bind(self):
        config = json.loads(self.config.read_text())
        config["origin"] = "https://192.0.2.1:443"
        self.config.write_text(json.dumps(config))
        with self.assertRaisesRegex(ValueError, "loopback"):
            self.send()
        self.assertFalse(self.state.exists())
        with self.assertRaisesRegex(ValueError, "loopback"):
            hub_http.Server(("0.0.0.0", 0), self.hub, ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER), {})

    def test_untrusted_certificate_is_refused(self):
        client = delivery_client.HTTPS(self.origin, lambda: self.send_token)
        with self.assertRaises(delivery_client.DeliveryError):
            client.request("/v1/delivery/status")
        self.assertEqual(self.receipt_count(), 0)

    def test_http_parser_errors_do_not_echo_request_text(self):
        context = ssl.create_default_context(cafile=str(self.cert))
        with socket.create_connection(("127.0.0.1", self.server.server_port), timeout=3) as conn:
            with context.wrap_socket(conn, server_hostname="127.0.0.1") as tls:
                tls.sendall(b"INVENTED-PRIVATE-METHOD /v1/work HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
                with tls.makefile("rb") as stream:
                    data = stream.read()
        headers, body = data.split(b"\r\n\r\n", 1)
        self.assertIn(b" 400 ", headers)
        self.assertEqual(json.loads(body), {"error": "bad_request"})

    def test_bad_envelope_field_type_has_safe_http_error(self):
        payload = dict(
            record_id="invented", record_revision=1, record_kind="usage_evidence", body={}
        )
        envelope = delivery_protocol.decode(
            self.wire_batch(delivery_protocol.record_items(payload, 1))
        )
        envelope["items"][0]["record_kind"] = []
        with self.assertRaises(delivery_client.DeliveryError) as raised:
            self.send_raw(delivery_protocol.encode(envelope))
        self.assertEqual((raised.exception.code, raised.exception.reason), (400, "bad_request"))
        self.assertEqual(self.receipt_count(), 0)

    def test_framing_and_token_are_checked_without_reading_body(self):
        prefix = b"POST /v1/work HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: 2\r\n"
        for headers, status in (
            (b"Transfer-Encoding: chunked\r\n", b" 411 "),
            (b"Authorization: Bearer invented-unrecognized-token\r\n", b" 401 "),
        ):
            with self.subTest(status=status):
                self.assertIn(status, self.raw_post(prefix + headers + b"\r\n"))

    def test_forged_envelope_identity_is_refused(self):
        payload = dict(
            record_id="invented", record_revision=1, record_kind="usage_evidence", body={}
        )
        batch = delivery_protocol.decode(
            self.wire_batch(delivery_protocol.record_items(payload, 1))
        )
        for field in ("installation_id", "enrollment_id"):
            with self.subTest(field=field):
                forged = dict(batch, **{field: hub_fields.new_machine_id()})
                with self.assertRaises(delivery_client.DeliveryError) as raised:
                    self.send_raw(delivery_protocol.encode(forged))
                self.assertEqual(
                    (raised.exception.code, raised.exception.reason), (403, "forbidden")
                )
        self.assertEqual(self.receipt_count(), 0)

    def test_request_deadline_covers_stall_and_trickle(self):
        self.server.request_timeout = 0.5
        work = (
            b"POST /v1/work HTTP/1.1\r\nHost: 127.0.0.1\r\n"
            b"Content-Type: application/json\r\nContent-Length: 100\r\n"
            + f"Authorization: Bearer {self.dispatcher_token}\r\n\r\n".encode()
        )
        for initial, trickle in ((b"G", b"E"), (work, b" "), (b"G", b"")):
            with self.subTest(body=initial == work, trickle=bool(trickle)), self.connect() as tls:
                tls.sendall(initial)
                # Each byte arrives faster than the timeout. The request as a whole does not.
                for _ in range(10):
                    time.sleep(0.08)
                    if trickle:
                        try:
                            tls.sendall(trickle)
                        except OSError:
                            break
                tls.settimeout(0.15)
                try:
                    received = tls.recv(1)
                except (TimeoutError, socket.timeout):
                    self.fail("request survived its total deadline")
                except OSError:
                    continue
                self.assertIn(received, (b"", b"H"))
        self.assertIn(b" 200 ", self.raw_post(b"GET /healthz HTTP/1.0\r\n\r\n"))

    def test_further_connections_wait_for_a_free_place(self):
        with ExitStack() as sockets:
            stalls = [sockets.enter_context(self.connect()) for _ in range(hub_http.CONNECTIONS)]
            with ThreadPoolExecutor(max_workers=1) as pool:
                reply = pool.submit(self.raw_post, b"GET /healthz HTTP/1.0\r\n\r\n")
                with self.assertRaises(FutureTimeoutError):
                    reply.result(timeout=0.3)
                stalls.pop().close()
                # The waiting connection was not refused. It is answered once a place is free.
                self.assertIn(b" 200 ", reply.result(timeout=3))

    def test_deep_json_and_database_failure_have_safe_replies(self):
        # Nearby depths exercise both the JSON parser and the recursive finite-value check.
        for depth in range(sys.getrecursionlimit() - 32, sys.getrecursionlimit(), 3):
            with self.subTest(depth=depth):
                raw = b'{"records":' + b"[" * depth + b"0" + b"]" * depth + b"}"
                with self.assertRaises(delivery_client.DeliveryError) as raised:
                    self.dispatcher.request("/v1/work", data=raw, expected=200)
                self.assertEqual(
                    (raised.exception.code, raised.exception.reason), (400, "bad_request")
                )
        for dependency, name, path, data in (
            (hub_store, "accept_work", "/v1/work", b'{"records":[]}'),
            (store, "open_readonly", f"/v1/scorecard?from={TS}&to={TS + 1}", None),
        ):
            with self.subTest(path=path), patch.object(
                dependency, name, side_effect=sqlite3.OperationalError("invented private detail")
            ):
                with self.assertRaises(delivery_client.DeliveryError) as raised:
                    self.dispatcher.request(path, data=data, expected=200)
                self.assertEqual(
                    (raised.exception.code, raised.exception.reason), (503, "unavailable")
                )

    def test_access_and_internal_failures_stay_silent(self):
        stderr = io.StringIO()
        health = b"GET /healthz HTTP/1.0\r\n\r\n"
        with redirect_stderr(stderr):
            self.assertIn(b" 200 ", self.raw_post(health))
            with patch.object(
                hub_http.Handler, "reply", side_effect=RuntimeError("invented secret")
            ):
                self.assertEqual(self.raw_post(health), b"")
        self.assertEqual(stderr.getvalue(), "")

    def test_sender_checks_its_own_certificate_config(self):
        other = self.root / "other.pem"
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
                "-subj",
                "/CN=invented-other",
                "-keyout",
                str(self.root / "other.key"),
                "-out",
                str(other),
            ],
            check=True,
            capture_output=True,
        )
        self.append(call())
        self.edit_config(ca_file=str(other))
        with self.assertRaises(delivery_client.DeliveryError):
            self.send()
        self.assertEqual(self.receipt_count(), 0)
        self.assertEqual(self.positions()[:2], (0, 0))

    def test_receipt_fields_must_match_and_enrollment_cannot_reuse_pending(self):
        self.append(call())
        reply = hub_http.Handler.reply
        for field, wrong in (
            ("accepted_delivery_seqs", [2]),
            ("enrollment_id", hub_fields.new_machine_id()),
            ("batch_sha256", "0" * 64),
            ("materialized_through", 0),
            ("projected_through", True),
        ):

            def mismatch(handler, status, payload):
                return reply(handler, status, dict(payload, **{field: wrong}))

            with self.subTest(field=field), patch.object(hub_http.Handler, "reply", mismatch):
                with self.assertRaisesRegex(delivery_client.DeliveryError, "receipt mismatch"):
                    self.send()
                self.assertEqual(self.positions()[:2], (0, 0))
        saved = self.positions()
        original = self.enrollment
        self.edit_config(enrollment_id=hub_fields.new_machine_id())
        with self.assertRaisesRegex(ValueError, "different enrollment"):
            self.send()
        self.assertEqual(self.positions(), saved)
        self.edit_config(enrollment_id=original)
        self.send()
        self.assertEqual((self.positions(), self.receipt_count()), ((1, 1, None), 1))

    def test_hub_transport_bypasses_environment_proxy_and_refuses_redirect(self):
        path = f"/v1/scorecard?from={TS}&to={TS + 1}"
        with socket.socket() as proxy:
            proxy.bind(("127.0.0.1", 0))
            with patch.dict(
                os.environ, https_proxy=f"http://127.0.0.1:{proxy.getsockname()[1]}", no_proxy=""
            ):
                client = delivery_client.HTTPS(
                    self.origin,
                    lambda: self.dispatcher_token,
                    context=ssl.create_default_context(cafile=str(self.cert)),
                )
                self.assertEqual(client.request(path)["rows"], [])
        original = hub_http.Handler.reply

        def redirect(handler, status, payload):
            if handler.path != path:
                return original(handler, status, payload)
            handler.send_response(302)
            handler.send_header("Location", "/healthz")
            handler.send_header("Content-Length", "0")
            handler.end_headers()

        with patch.object(hub_http.Handler, "reply", redirect):
            with self.assertRaises(delivery_client.DeliveryError) as raised:
                client.request(path)
            self.assertEqual(raised.exception.code, 302)

    def test_item_count_limit_survives_shared_decode(self):
        envelope = delivery_protocol.decode(
            self.wire_batch(
                delivery_protocol.record_items(
                    dict(
                        record_id="invented",
                        record_revision=1,
                        record_kind="usage_evidence",
                        body={},
                    ),
                    1,
                )
            )
        )
        envelope["items"] *= 501
        with self.assertRaises(delivery_client.DeliveryError) as raised:
            self.send_raw(delivery_protocol.encode(envelope))
        self.assertEqual((raised.exception.code, raised.exception.reason), (413, "too_large"))

    def assert_wrong_token_receipts(self, count, minimum_size):
        self.edit_config(token="invented-wrong-token")
        self.append(
            *(
                dict(
                    call(f"x:rejected-{index}"),
                    fresh_in=123456789,
                    cache_read=234567890,
                    cache_write=345678901,
                    out=456789012,
                    reasoning=567890123,
                    cache_write_5m=678901234,
                    cache_write_1h=789012345,
                    usage_kind="observed",
                )
                for index in range(count)
            )
        )
        reasons = []
        for _ in range(40):
            with self.assertRaises(delivery_client.DeliveryError) as raised:
                self.send()
            reasons.append(raised.exception.reason)
        observed, delivered, pending = self.positions()
        self.assertGreaterEqual(len(pending), minimum_size)
        self.assertEqual(len(delivery_protocol.decode(pending)["items"]), count)
        self.assertEqual((observed, delivered, self.receipt_count()), (0, 0, 0))
        self.assertEqual(reasons.count("unauthorized"), 40, reasons)

    def test_wrong_token_returns_all_small_batch_replies(self):
        with patch.object(
            self.server, "shutdown_request", wraps=self.server.shutdown_request
        ) as shutdown:
            self.assert_wrong_token_receipts(1, 700)
            with ExitStack() as slots:
                for _ in range(hub_http.CONNECTIONS):
                    self.assertTrue(self.server.slots.acquire(timeout=1))
                    slots.callback(self.server.slots.release)
        self.assertEqual(shutdown.call_count, 40)

    def test_wrong_token_returns_all_large_batch_replies(self):
        self.assert_wrong_token_receipts(400, 350 * 1024)

    def test_wrong_token_slow_body_is_discarded_only_until_deadline(self):
        self.server.request_timeout = 0.7
        closed = threading.Event()
        shutdown = self.server.shutdown_request

        def mark_closed(conn):
            shutdown(conn)
            closed.set()

        with patch.object(self.server, "shutdown_request", mark_closed), self.connect() as tls:
            tls.sendall(
                b"POST /v1/work HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\n"
                b"Authorization: Bearer invented-wrong-token\r\nContent-Length: 999\r\n\r\n{"
            )
            with tls.makefile("rb") as reply:
                self.assertIn(b" 401 ", reply.readline())
                for line in reply:
                    if line == b"\r\n":
                        break
                self.assertEqual(
                    reply.read(len(b'{"error":"unauthorized"}')), b'{"error":"unauthorized"}'
                )
            self.assertFalse(closed.wait(0.05), "the hub closed before discarding the partial body")
            for _ in range(12):
                if closed.wait(0.08):
                    break
                try:
                    tls.sendall(b" ")
                except OSError:
                    self.assertTrue(closed.wait(0.1), "the hub did not shut down cleanly")
                    break
            self.assertTrue(closed.is_set(), "the hub reset the deadline while discarding")


class _HealthClickHouse:
    database = "erg_hub"
    table = "calls"

    def __init__(self, *, ping=True, parts=None, parts_error=False):
        self._ping = ping
        self._parts = parts
        self._parts_error = parts_error
        self.parts_queries = 0

    def ping(self):
        if isinstance(self._ping, BaseException):
            raise self._ping
        return bool(self._ping)

    def query_tsv(self, sql, params=None):
        self.parts_queries += 1
        if self._parts_error:
            raise RuntimeError("parts unavailable")
        if self._parts is None:
            return []
        return [[str(self._parts)]]

    def close(self):
        return None


class HybridHealthReportTest(unittest.TestCase):
    def _store(self, client):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        store = hub_hybrid.HybridStore(Path(temp.name) / "meta.db", client)
        store.meta.initialize()
        self.addCleanup(store.close)
        return store

    def test_reachable_clickhouse_reports_active_parts(self):
        client = _HealthClickHouse(parts=4)
        health = self._store(client).health()
        self.assertEqual(health["store"], "hybrid")
        self.assertEqual(health["backend"], "clickhouse-hybrid")
        self.assertEqual(health["status"], "ok")
        self.assertEqual(health["clickhouse"], {"reachable": True, "active_parts": 4})
        self.assertEqual(health["pending_batches"], 0)
        self.assertEqual(client.parts_queries, 1)

    def test_failed_ping_is_degraded_and_does_not_query_parts(self):
        client = _HealthClickHouse(ping=RuntimeError("down"))
        health = self._store(client).health()
        self.assertEqual(health["status"], "degraded")
        self.assertEqual(health["clickhouse"], {"reachable": False, "active_parts": None})
        self.assertEqual(client.parts_queries, 0)

    def test_parts_query_failure_stays_reachable_with_null_count(self):
        client = _HealthClickHouse(parts_error=True)
        health = self._store(client).health()
        self.assertEqual(health["status"], "ok")
        self.assertEqual(health["clickhouse"], {"reachable": True, "active_parts": None})
