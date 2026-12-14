"""Unit tests for ClickHouseClient against an in-process mock HTTP server."""

import http.server
import threading
import unittest
import urllib.parse

from test_hub_rowbinary import sample_row

from erg import hub_clickhouse as ch
from erg.hub_fields import HubError


class MockClickHouse(http.server.ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self):
        self.requests = []
        self.next_status = 200
        self.next_body = b"1\n"
        self.drop_first = False
        super().__init__(("127.0.0.1", 0), _MockHandler)


class _MockHandler(http.server.BaseHTTPRequestHandler):
    server: MockClickHouse

    def log_message(self, format, *args):
        pass

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length) if length else b""
        if self.server.drop_first:
            self.server.drop_first = False
            self.close_connection = True
            return
        parsed = urllib.parse.urlsplit(self.path)
        params = dict(urllib.parse.parse_qsl(parsed.query))
        self.server.requests.append((params, body))
        payload = self.server.next_body
        status = self.server.next_status
        self.send_response(status)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


class ClickHouseClientTest(unittest.TestCase):
    def setUp(self):
        self.mock = MockClickHouse()
        self.thread = threading.Thread(
            target=self.mock.serve_forever, kwargs={"poll_interval": 0.01}
        )
        self.thread.start()
        self.addCleanup(self.mock.server_close)
        self.addCleanup(self.thread.join)
        self.addCleanup(self.mock.shutdown)
        self.client = ch.ClickHouseClient(f"http://127.0.0.1:{self.mock.server_port}")
        self.addCleanup(self.client.close)

    def test_loopback_validation_refuses_non_loopback_or_credentials(self):
        for bad in (
            "http://0.0.0.0:18123",
            "http://192.168.1.5:18123",
            "https://127.0.0.1:18123",
            "http://user:pass@127.0.0.1:18123",
        ):
            with self.assertRaises(ValueError):
                ch.ClickHouseClient(bad)

    def test_ping_schema_insert_and_query_round_trip(self):
        self.assertTrue(self.client.ping())
        self.client.ensure_schema()
        self.assertIn("CREATE DATABASE IF NOT EXISTS erg_hub", self.mock.requests[-2][0]["query"])
        self.assertIn("ReplacingMergeTree(ver)", self.mock.requests[-1][0]["query"])

        row = sample_row()
        self.assertEqual(self.client.insert_calls([]), 0)
        self.assertEqual(self.client.insert_calls([row]), 1)
        params, body = self.mock.requests[-1]
        self.assertEqual(params["async_insert"], "1")
        self.assertEqual(params["wait_for_async_insert"], "1")
        self.assertIn("FORMAT RowBinary", params["query"])
        self.assertEqual(ch.decode_calls(body), [row])

        self.mock.next_body = b"1\tgpt-5.5\t5\n2\tother\t9\n"
        self.assertEqual(
            self.client.query_tsv("SELECT session, model, count() FROM erg_hub.calls"),
            [["1", "gpt-5.5", "5"], ["2", "other", "9"]],
        )
        self.assertNotIn("do_not_merge_across_partitions_select_final", self.mock.requests[-1][0])

        self.client.query_tsv("SELECT DISTINCT model FROM erg_hub.calls FINAL WHERE session = 99")
        self.assertEqual(
            self.mock.requests[-1][0]["do_not_merge_across_partitions_select_final"], "1"
        )

        self.mock.next_body = ch.encode_calls([row])
        self.assertEqual(self.client.query_calls("session = 99"), [row])
        self.assertEqual(
            self.mock.requests[-1][0]["do_not_merge_across_partitions_select_final"], "1"
        )
        self.assertIn(
            b"FINAL WHERE (session = 99) AND is_deleted = 0 FORMAT RowBinary",
            self.mock.requests[-1][1],
        )
        self.assertEqual(self.client.query_calls("session = 99", include_deleted=True), [row])
        self.assertEqual(
            self.mock.requests[-1][0]["do_not_merge_across_partitions_select_final"], "1"
        )
        self.assertIn(b"FINAL WHERE session = 99 FORMAT RowBinary", self.mock.requests[-1][1])

    def test_retries_stale_keepalive_and_maps_errors_to_hub_503(self):
        self.assertTrue(self.client.ping())
        self.mock.drop_first = True
        self.assertTrue(self.client.ping())

        self.mock.next_status = 500
        self.mock.next_body = b"DB::Exception: internal details"
        with self.assertRaises(HubError) as raised:
            self.client.insert_calls([sample_row()])
        self.assertEqual((raised.exception.status, raised.exception.code), (503, "unavailable"))
        self.assertFalse(self.client.ping())

        dead = ch.ClickHouseClient("http://127.0.0.1:1", timeout=0.2)
        self.addCleanup(dead.close)
        self.assertFalse(dead.ping())
        with self.assertRaises(HubError) as conn_err:
            dead.ensure_schema()
        self.assertEqual((conn_err.exception.status, conn_err.exception.code), (503, "unavailable"))
