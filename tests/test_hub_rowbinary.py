"""Unit tests for ClickHouse RowBinary encoding, schema DDL, and version keys."""

import hashlib
import unittest

from erg import hub_clickhouse as ch


def sample_row(**overrides):
    defaults = dict(
        call_key=hashlib.sha256(b"claude\0call-1").digest(),
        computer=3,
        generation=2,
        revision=41,
        ver=ch.version_key(2, 41),
        content_hash=hashlib.sha256(b"body-1").digest(),
        session=99,
        ts=1796083200,
        model=7,
        kind=0,
        usage_kind=1,
        fresh_in=120,
        cache_read=30,
        cache_write=0,
        out=55,
        reasoning=0,
        cache_write_5m=10,
        cache_write_1h=0,
        apart=0,
    )
    defaults.update(overrides)
    return ch.CallRow(**defaults)


class RowBinaryTest(unittest.TestCase):
    def test_round_trip_preserves_binary_hashes_nulls_and_large_uint64(self):
        r1 = sample_row()
        r2 = sample_row(
            call_key=b"\x00" * 32,
            content_hash=b"\xff" * 32,
            kind=None,
            usage_kind=None,
            fresh_in=None,
            cache_read=0,
            cache_write=None,
            out=2**63 - 1,
            reasoning=None,
            cache_write_5m=None,
            cache_write_1h=None,
            apart=1,
            is_deleted=1,
        )
        encoded = ch.encode_calls([r1, r2])
        self.assertEqual(ch.decode_calls(encoded), [r1, r2])
        # Verify binary 32-byte hashes (no 64-byte hex expansion): 112-byte head + 27 trailing bytes.
        self.assertEqual(
            len(ch.encode_call_row(r2)), 112 + 1 + 1 + 1 + 9 + 1 + 9 + 1 + 1 + 1 + 1 + 1
        )

    def test_validation_rejects_bad_digests_apart_and_truncated_input(self):
        with self.assertRaises(ValueError):
            ch.encode_call_row(sample_row(call_key=b"short"))
        with self.assertRaises(ValueError):
            ch.encode_call_row(sample_row(content_hash=b"x" * 64))
        with self.assertRaises(ValueError):
            ch.encode_call_row(sample_row(apart=2))
        with self.assertRaises(ValueError):
            ch.encode_call_row(sample_row(is_deleted=2))
        raw = ch.encode_call_row(sample_row())
        with self.assertRaises(ValueError):
            ch.decode_calls(raw[:-1])
        with self.assertRaises(ValueError):
            ch.decode_calls(raw[:10])

    def test_version_key_ordering_and_bounds(self):
        self.assertLess(ch.version_key(1, ch.MAX_REVISION), ch.version_key(2, 0))
        with self.assertRaises(ValueError):
            ch.version_key(-1, 0)
        with self.assertRaises(ValueError):
            ch.version_key(1, ch.MAX_REVISION + 1)

    def test_ddl_uses_fixed_string_32_and_replacing_merge_tree(self):
        ddl = ch.calls_ddl("erg_hub", "calls")
        self.assertIn("call_key FixedString(32)", ddl)
        self.assertIn("content_hash FixedString(32)", ddl)
        self.assertIn("is_deleted UInt8", ddl)
        self.assertIn("'UTC'", ddl)
        self.assertIn("ENGINE = ReplacingMergeTree(ver)", ddl)
        self.assertIn("ORDER BY (session, call_key, computer)", ddl)
        self.assertEqual(ch.partition_key(1769903999), 202601)
        self.assertEqual(ch.partition_key(1769904000), 202602)
        self.assertEqual(ch.partition_key(5000000000), 210602)
        with self.assertRaises(ValueError):
            ch.calls_ddl("bad;drop", "calls")
