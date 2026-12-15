"""Contract tests for the engine-neutral HubStore interface."""

import json
import os
import socket
import ssl
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from test_hub_end_to_end import HubServerCase
from test_hub_store import TS, call, job

from erg import (
    delivery_client,
    delivery_protocol,
    hub_backend,
    hub_fields,
    hub_http,
    hub_store,
    unified,
)


class FakeHubStore:
    """In-memory HubStore with no SQLite dependency, proving hub_http isolation."""

    def __init__(self):
        self.initialized = False
        self.closed = False
        self.delivered = {}
        self.fail_next = None

    def initialize(self, card=None):
        self.initialized = True

    def accept_batch(self, raw, digest, *, enrollment, machine, generation, card=None):
        if self.fail_next is not None:
            error, self.fail_next = self.fail_next, None
            raise error
        seq = self.delivered.get((machine, generation), 0) + 1
        self.delivered[machine, generation] = seq
        return dict(
            protocol_version=1,
            batch_id="00000000-0000-4000-8000-000000000001",
            batch_sha256=digest,
            enrollment_id=enrollment,
            destination_generation=str(generation),
            state="accepted",
            accepted_delivery_seqs=[seq],
            materialized_through=seq,
            projected_through=seq,
        )

    def accept_work(self, records):
        return dict(stored=len(records), unchanged=0, older=0)

    def delivery_status(self, machine, generation):
        return self.delivered.get((machine, generation), 0)

    def scorecard(self, start, end, card=None):
        return {"from": start, "to": end, "ambiguous_calls": 0, "rows": []}

    def close_expired(self, now, card=None, *, stop=None):
        return 2

    def run_daily_closing(
        self, *, now, monotonic, start_wall, start_monotonic, card=None, stop=None
    ):
        return dict(ran=True, closed=1, skip_reason=None)

    def status(self, now=None):
        return dict(late_calls=0, closing={"enabled": True}, held_groups=[])

    def health(self):
        return {"status": "ok", "backend": "fake"}

    def close(self):
        self.closed = True


class HubBackendContractTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        HubServerCase.setUpClass.__func__(cls)

    def test_both_adapters_satisfy_hub_store_protocol(self):
        self.assertIsInstance(FakeHubStore(), hub_backend.HubStore)
        with tempfile.TemporaryDirectory() as tmp:
            self.assertIsInstance(
                hub_store.SQLiteHubStore(Path(tmp) / "hub.db"), hub_backend.HubStore
            )

    def test_server_runs_against_non_sqlite_backend_without_touching_disk(self):
        with tempfile.TemporaryDirectory() as tmp:
            unused_db = Path(tmp) / "never-created.db"
            backend = FakeHubStore()
            send_tok, disp_tok = os.urandom(32).hex(), os.urandom(32).hex()
            machine, enrollment = hub_fields.new_machine_id(), hub_fields.new_machine_id()
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ctx.load_cert_chain(self.cert, self.key)
            server = hub_http.Server(
                ("127.0.0.1", 0),
                unused_db,
                ctx,
                {
                    send_tok: hub_http.Grant("send", enrollment, machine, 1),
                    disp_tok: hub_http.Grant("dispatcher"),
                },
                backend=backend,
            )
            worker = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
            worker.start()
            try:
                self.assertTrue(backend.initialized)
                self.assertFalse(unused_db.exists())
                self.assertIsNone(server.writer)
                self.assertIsNone(server._checkpoint_thread)
                origin = f"https://127.0.0.1:{server.server_port}"
                c_ctx = ssl.create_default_context(cafile=str(self.cert))
                sender = delivery_client.HTTPS(origin, lambda: send_tok, context=c_ctx)
                disp = delivery_client.HTTPS(origin, lambda: disp_tok, context=c_ctx)
                with socket.create_connection(("127.0.0.1", server.server_port), timeout=3) as raw:
                    with c_ctx.wrap_socket(raw, server_hostname="127.0.0.1") as tls:
                        tls.sendall(b"GET /healthz HTTP/1.0\r\nHost: 127.0.0.1\r\n\r\n")
                        _, body = tls.makefile("rb").read().split(b"\r\n\r\n", 1)
                self.assertEqual(json.loads(body), {"status": "ok", "backend": "fake"})
                self.assertEqual(sender.request("/v1/delivery/status")["delivered_through"], 0)
                payload = b'{"synthetic":true}'
                receipt = sender.submit(
                    payload, delivery_protocol.digest(payload), sent_at=TS, version="test"
                )
                self.assertEqual(receipt["materialized_through"], 1)
                self.assertEqual(sender.request("/v1/delivery/status")["delivered_through"], 1)
                self.assertEqual(
                    disp.request(
                        "/v1/work",
                        data=delivery_protocol.encode({"records": [job()]}),
                        expected=200,
                    ),
                    {"stored": 1, "unchanged": 0, "older": 0},
                )
                self.assertEqual(disp.request(f"/v1/scorecard?from={TS}&to={TS + 1}")["rows"], [])
                backend.fail_next = hub_fields.HubError(503, "unavailable")
                with self.assertRaises(delivery_client.DeliveryError) as raised:
                    sender.submit(
                        payload, delivery_protocol.digest(payload), sent_at=TS, version="test"
                    )
                self.assertEqual(
                    (raised.exception.code, raised.exception.reason), (503, "unavailable")
                )
                self.assertEqual(server.close_expired(TS), 2)
                self.assertTrue(server.run_daily_closing()["ran"])
                self.assertFalse(unused_db.exists())
            finally:
                server.shutdown()
                worker.join()
                server.server_close()
            self.assertTrue(backend.closed)

    def test_sqlite_hub_store_round_trip(self):
        with tempfile.TemporaryDirectory() as tmp:
            rates = Path(tmp) / "prices.json"
            rates.write_text('{"entries":[]}')
            machine, enrollment = hub_fields.new_machine_id(), hub_fields.new_machine_id()
            identity, _, kind, ts, payload, chash = unified.normalize(machine, call())
            record = hub_fields.reduce_observation(
                dict(
                    event_id=identity,
                    machine=machine,
                    kind=kind,
                    ts=ts,
                    payload=payload,
                    content_hash=chash,
                    seq=1,
                ),
                machine,
            )
            raw = delivery_protocol.batch(
                dict(
                    enrollment_id=enrollment,
                    installation_id=machine,
                    destination_generation="1",
                ),
                delivery_protocol.record_items(record, 1),
            )
            with patch.dict(os.environ, ERG_PRICE_LEDGER=str(rates)), patch.object(
                hub_store.shutil,
                "disk_usage",
                return_value=type("Disk", (), {"free": 9_000_000_000})(),
            ):
                backend = hub_store.SQLiteHubStore(Path(tmp) / "hub.db")
                backend.initialize()
                try:
                    self.assertEqual(backend.delivery_status(machine, 1), 0)
                    receipt = backend.accept_batch(
                        raw,
                        delivery_protocol.digest(raw),
                        enrollment=enrollment,
                        machine=machine,
                        generation=1,
                    )
                    self.assertEqual(receipt["materialized_through"], 1)
                    self.assertEqual(backend.delivery_status(machine, 1), 1)
                    self.assertEqual(backend.accept_work([job()])["stored"], 1)
                    self.assertEqual(backend.scorecard(TS, TS + 1)["rows"][0]["calls"], 1)
                    self.assertEqual(backend.status(TS)["late_calls"], 0)
                    self.assertEqual(backend.close_expired(TS), 0)
                    self.assertEqual(backend.health()["status"], "ok")
                finally:
                    backend.close()
