import io
import json
import os
import socket
import ssl
import subprocess
import tempfile
import threading
import unittest
from contextlib import closing, redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from test_hub_store import TS, call, job

from erg import (
    cli,
    delivery_client,
    delivery_protocol,
    hub_fields,
    hub_http,
    hub_send,
    hub_store,
    store,
    unified,
)


class HubWireTest(unittest.TestCase):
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
        self.server = hub_http.make_server(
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
            return db.execute("SELECT count(*) FROM hub_receipts").fetchone()[0]

    def raw_post(self, raw):
        address = ("127.0.0.1", self.server.server_port)
        context = ssl.create_default_context(cafile=str(self.cert))
        with socket.create_connection(address, timeout=3) as conn:
            with context.wrap_socket(conn, server_hostname=address[0]) as tls:
                tls.sendall(raw)
                with tls.makefile("rb") as stream:
                    return stream.readline()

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
            self.assertEqual(db.execute("SELECT count(*) FROM observations").fetchone()[0], 0)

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
            hub_http.make_server(
                ("0.0.0.0", 0), self.hub, ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER), {}
            )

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
