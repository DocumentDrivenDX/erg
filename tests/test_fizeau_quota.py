import copy
import json
import unittest

from erg import fizeau_quota

TS = 1760000000

# Invented sentinels placed at the real cache paths; none may appear in
# any stored field. Values are synthetic, never from a live cache file.
EMAIL = "owner@private.invalid"
ORG = "Acme-PRIVATE-SENTINEL"
ACCOUNT_ID = "acct-PRIVATE-SENTINEL"
TOKEN = "tok-PRIVATE-SENTINEL"
SUB_ID = "sub-PRIVATE-SENTINEL"
DOLLARS = "$9.99-USD-PRIVATE-SENTINEL"

CAPTURED = "2026-10-16T12:00:00Z"

ALLOWED_KEYS = {
    "t",
    "uid",
    "ts",
    "tool",
    "session",
    "installation",
    "provider",
    "account_key",
    "subscription_key",
    "plan",
    "limit_id",
    "window",
    "used_percent",
    "window_minutes",
    "resets_at",
    "reset_credits_available",
    "event",
    "provenance",
    "occurred_at",
}


def fixture():
    """Synthetic fizeau quota caches in the exact on-disk shape written by
    fizeau v0.17.5 (QuotaWindow / AccountInfo JSON), with invented values:
    one snapshot per tool under ~/.local/state/fizeau."""
    return {
        # anthropic.ClaudeQuotaSnapshot: headroom counts plus windows.
        "claude": {
            "captured_at": CAPTURED,
            "five_hour_remaining": 120,
            "five_hour_limit": 200,
            "weekly_remaining": 40,
            "weekly_limit": 100,
            "windows": [
                {
                    "name": "5h",
                    "limit_id": "five_hour",
                    "window_minutes": 300,
                    "used_percent": 40.0,
                    "resets_at": "in 3 hours",
                    "resets_at_unix": 1770000000,
                    "state": "ok",
                },
                {
                    # Phrase-only reset: the row clock must stay null.
                    "name": "7d",
                    "limit_id": "weekly",
                    "limit_name": "Weekly limit",
                    "window_minutes": 10080,
                    "used_percent": 60.0,
                    "resets_at": "in 2 days",
                    "state": "ok",
                },
            ],
            "source": "pty",
            "account": {"email": EMAIL, "plan_type": "max", "org_name": ORG},
        },
        # codexQuotaSnapshot.
        "codex": {
            "captured_at": CAPTURED,
            "windows": [
                {
                    "name": "primary",
                    "limit_id": "codex_primary",
                    "window_minutes": 300,
                    "used_percent": 0.0,
                    "resets_at_unix": 1770000300,
                    "state": "ok",
                },
                {
                    # No percentage key: stays null, never a zero.
                    "name": "secondary",
                    "limit_id": "codex_secondary",
                    "window_minutes": 10080,
                    "state": "ok",
                },
            ],
            "source": "pty",
            "account": {"email": EMAIL, "plan_type": "plus"},
        },
        # geminiQuotaSnapshot with its free-form detail. The Gemini parser
        # never sets WindowMinutes, so real caches carry 0 there.
        "gemini": {
            "captured_at": CAPTURED,
            "windows": [
                {
                    "name": "spark",
                    "limit_id": "gemini_spark",
                    "window_minutes": 0,
                    "used_percent": 10.0,
                    "resets_at_unix": 1770600000,
                    "state": "ok",
                },
                {
                    "name": "pro",
                    "limit_id": "gemini_pro",
                    "window_minutes": 0,
                    "used_percent": None,
                    "state": "unknown",
                },
            ],
            "source": "pty",
            "account": {"email": EMAIL, "plan_type": "pro", "org_name": ORG},
            "detail": "model manage quota capture",
        },
        # grokQuotaSnapshot; a window without limit_id (omitempty).
        "grok": {
            "captured_at": CAPTURED,
            "windows": [
                {
                    "name": "5h",
                    "window_minutes": 300,
                    "used_percent": 5.0,
                    "resets_at_unix": 1770000600,
                    "state": "ok",
                },
            ],
            "source": "pty",
            "account": {"email": EMAIL, "plan_type": "superfast", "org_name": ORG},
        },
        # Keys outside the four tools, and non-dict values, are ignored.
        "qwen-router": {"windows": [{"name": "5h", "used_percent": 99.0}]},
        "cursor": "not-a-snapshot",
    }


class FizeauQuota(unittest.TestCase):
    def rows(self, source=None):
        return fizeau_quota.events(fixture() if source is None else source, TS)

    def tool_rows(self, tool):
        return [r for r in self.rows() if r["tool"] == tool]

    def test_one_row_per_window(self):
        rows = self.rows()
        self.assertEqual(
            [(r["tool"], r["window"]) for r in rows],
            [
                ("claude", "5h"),
                ("claude", "7d"),
                ("codex", "primary"),
                ("codex", "secondary"),
                ("gemini", "spark"),
                ("gemini", "pro"),
                ("grok", "5h"),
            ],
        )
        # A quota window is never a session token row.
        for row in rows:
            self.assertEqual(row["t"], "quota")
            self.assertEqual(row["session"], "")
            self.assertEqual(row["installation"], "")
            self.assertEqual(row["ts"], TS)
            self.assertEqual(row["event"], "snapshot")
            self.assertEqual(row["provenance"], "fizeau_quota_cache")
            self.assertIsNone(row["reset_credits_available"])
            self.assertIsNone(row["occurred_at"])

    def test_window_fields_and_plan(self):
        row = self.tool_rows("claude")[0]
        self.assertEqual(row["limit_id"], "five_hour")
        self.assertEqual(row["window"], "5h")
        self.assertEqual(row["used_percent"], 40.0)
        self.assertEqual(row["window_minutes"], 300)
        # The row clock is resets_at_unix, not the "in 3 hours" phrase.
        self.assertEqual(row["resets_at"], 1770000000)
        self.assertEqual(row["plan"], "max")
        self.assertEqual(row["tool"], "claude")
        self.assertEqual(row["provider"], "claude")

    def test_phrase_reset_never_parsed(self):
        row = self.tool_rows("claude")[1]
        self.assertEqual(row["window"], "7d")
        self.assertIsNone(row["resets_at"])
        stored = json.dumps(row)
        self.assertNotIn("in 2 days", stored)
        self.assertNotIn("limit_name", stored)
        self.assertNotIn("Weekly limit", stored)
        self.assertNotIn("state", stored)

    def test_missing_percent_stays_null_zero_stays_zero(self):
        by_name = {r["window"]: r for r in self.tool_rows("codex")}
        self.assertIsNone(by_name["secondary"]["used_percent"])
        # A reported zero percentage is a real reading, not a missing one.
        self.assertEqual(by_name["primary"]["used_percent"], 0.0)
        gemini = {r["window"]: r for r in self.tool_rows("gemini")}
        self.assertIsNone(gemini["pro"]["used_percent"])
        self.assertEqual(gemini["spark"]["used_percent"], 10.0)

    def test_missing_limit_id_is_null(self):
        row = self.tool_rows("grok")[0]
        self.assertIsNone(row["limit_id"])
        self.assertEqual(row["window"], "5h")

    def test_duplicate_and_unnamed_windows_get_distinct_uids(self):
        window = {"name": "5h", "limit_id": "five_hour", "used_percent": 1.0}
        rows = fizeau_quota.events({"claude": {"windows": [dict(window), dict(window)]}}, TS)
        self.assertEqual(len(rows), 2)
        self.assertNotEqual(rows[0]["uid"], rows[1]["uid"])
        unnamed = {"used_percent": 1.0}
        rows = fizeau_quota.events({"grok": {"windows": [dict(unnamed), dict(unnamed)]}}, TS)
        self.assertEqual(len(rows), 2)
        self.assertIsNone(rows[0]["window"])
        self.assertNotEqual(rows[0]["uid"], rows[1]["uid"])

    def test_nonpositive_reset_unix_is_null(self):
        rows = fizeau_quota.events(
            {
                "codex": {
                    "windows": [
                        {"name": "a", "resets_at_unix": 0, "used_percent": 1.0},
                        {"name": "b", "resets_at_unix": -5, "used_percent": 1.0},
                    ]
                }
            },
            TS,
        )
        self.assertEqual([r["resets_at"] for r in rows], [None, None])

    def test_fractional_reset_unix_below_one_is_null(self):
        # A fractional clock is not a reset reading; it must stay null rather
        # than truncate to zero and record 0 as an available reset clock.
        rows = fizeau_quota.events(
            {"codex": {"windows": [{"name": "a", "resets_at_unix": 0.5, "used_percent": 1.0}]}},
            TS,
        )
        self.assertEqual(len(rows), 1)
        self.assertIsNone(rows[0]["resets_at"])

    def test_reset_unix_beyond_iso_epoch_bound_is_null(self):
        # Clocks past the portable ISO epoch bound (9999-12-31T23:59:59Z)
        # stay null instead of being retained as bogus reset figures.
        rows = fizeau_quota.events(
            {"codex": {"windows": [{"name": "a", "resets_at_unix": 2**40, "used_percent": 1.0}]}},
            TS,
        )
        self.assertEqual(len(rows), 1)
        self.assertIsNone(rows[0]["resets_at"])

    def test_missing_account_or_plan_type(self):
        window = {"name": "5h", "used_percent": 1.0}
        for account in (None, {}, {"email": EMAIL}, {"plan_type": "  "}):
            cache = {"windows": [dict(window)]}
            if account is not None:
                cache["account"] = account
            rows = fizeau_quota.events({"claude": cache}, TS)
            self.assertEqual(len(rows), 1)
            self.assertIsNone(rows[0]["plan"])

    def test_missing_or_nonpositive_window_minutes_is_null(self):
        rows = fizeau_quota.events(
            {
                "claude": {
                    "windows": [
                        {"name": "a", "used_percent": 1.0},
                        {"name": "b", "window_minutes": 0, "used_percent": 1.0},
                        {"name": "c", "window_minutes": -30, "used_percent": 1.0},
                    ]
                }
            },
            TS,
        )
        self.assertEqual([r["window_minutes"] for r in rows], [None, None, None])
        # The fixture's Gemini caches carry the real parser's zero length.
        for row in self.tool_rows("gemini"):
            self.assertIsNone(row["window_minutes"])

    def test_negative_used_percent_is_null(self):
        rows = fizeau_quota.events(
            {"grok": {"windows": [{"name": "5h", "used_percent": -1.0}]}}, TS
        )
        self.assertIsNone(rows[0]["used_percent"])

    def test_hostile_values_are_rejected_and_reported(self):
        # Unpaired surrogates and integers past SQLite's signed 64-bit domain
        # crash the store's binds downstream, so their windows are dropped
        # before emission and reported for degraded-source counting.
        rejects = []
        caches = {
            "claude": {
                "windows": [
                    {"name": "5h\ud800", "used_percent": 1.0},
                    {"name": "ok", "used_percent": 2.0},
                    {"name": "big-clock", "resets_at_unix": 2**63},
                    {"name": "big-percent", "used_percent": 2**64},
                    {"name": "big-minutes", "window_minutes": 2**70},
                ]
            }
        }
        rows = fizeau_quota.events(caches, TS, rejects)
        # The oversized reset clock clamps to null (beyond the portable ISO
        # epoch bound) instead of rejecting the window; the remaining hostile
        # values still drop their windows and report their positions.
        self.assertEqual([r["window"] for r in rows], ["ok", "big-clock"])
        big_clock = next(r for r in rows if r["window"] == "big-clock")
        self.assertIsNone(big_clock["resets_at"])
        self.assertEqual(rejects, [("claude", 0), ("claude", 3), ("claude", 4)])

    def test_huge_float_is_rejected(self):
        rejects = []
        rows = fizeau_quota.events(
            {
                "claude": {
                    "windows": [
                        {"name": "5h", "used_percent": 1e308},
                        {"name": "ok", "used_percent": 12.5},
                    ]
                }
            },
            TS,
            rejects,
        )
        self.assertEqual([r["window"] for r in rows], ["ok"])
        self.assertEqual(rows[0]["used_percent"], 12.5)
        self.assertEqual(rejects, [("claude", 0)])

    def test_float_past_int64_domain_is_rejected(self):
        rejects = []
        rows = fizeau_quota.events(
            {
                "claude": {
                    "windows": [
                        {"name": "5h", "used_percent": float(2**64)},
                        {"name": "7d", "window_minutes": float(2**64)},
                        {"name": "ok", "used_percent": 2.0},
                    ]
                }
            },
            TS,
            rejects,
        )
        self.assertEqual([r["window"] for r in rows], ["ok"])
        self.assertEqual(rejects, [("claude", 0), ("claude", 1)])

    def test_fractional_window_minutes_is_rejected(self):
        rejects = []
        rows = fizeau_quota.events(
            {
                "claude": {
                    "windows": [
                        {"name": "5h", "window_minutes": 1.5, "used_percent": 1.0},
                        {"name": "ok", "window_minutes": 300.0, "used_percent": 2.0},
                    ]
                }
            },
            TS,
            rejects,
        )
        self.assertEqual([r["window"] for r in rows], ["ok"])
        self.assertEqual(rows[0]["window_minutes"], 300)
        self.assertEqual(rejects, [("claude", 0)])

    def test_hostile_plan_degrades_every_window(self):
        # The plan label rides on every row of a cache, so one hostile label
        # drops all of that cache's windows and reports each position.
        cache = {"windows": [{"name": "a"}, {"name": "b"}], "account": {"plan_type": "max\ud800"}}
        rejects = []
        rows = fizeau_quota.events({"grok": cache}, TS, rejects)
        self.assertEqual(rows, [])
        self.assertEqual(rejects, [("grok", 0), ("grok", 1)])

    def test_identity_and_money_sentinels_not_stored(self):
        # Go's decoder ignores unknown JSON keys, so a cache file can carry
        # fields beyond AccountInfo; none of them may surface in a row.
        cache = {
            "captured_at": CAPTURED,
            "windows": [{"name": "5h", "limit_id": "five_hour", "used_percent": 1.0}],
            "source": "pty",
            "account": {
                "email": EMAIL,
                "plan_type": "max",
                "org_name": ORG,
                "account_id": ACCOUNT_ID,
                "access_token": TOKEN,
                "subscription_id": SUB_ID,
                "cost_usd": DOLLARS,
            },
        }
        rows = fizeau_quota.events({"claude": cache}, TS)
        stored = json.dumps(rows)
        for secret in (EMAIL, ORG, ACCOUNT_ID, TOKEN, SUB_ID, DOLLARS):
            self.assertNotIn(secret, stored)
        for row in rows:
            self.assertTrue(set(row) <= ALLOWED_KEYS, sorted(set(row) - ALLOWED_KEYS))

    def test_claude_headroom_counts_make_no_rows(self):
        # five_hour_remaining/_limit and weekly_remaining/_limit are counts,
        # not windows; only the two windows above yield rows.
        self.assertEqual(len(self.tool_rows("claude")), 2)

    def test_no_identity_or_money_stored(self):
        stored = json.dumps(self.rows())
        for secret in (EMAIL, ORG, "model manage quota capture", "pty"):
            self.assertNotIn(secret, stored)
        for row in self.rows():
            self.assertTrue(set(row) <= ALLOWED_KEYS, sorted(set(row) - ALLOWED_KEYS))
            # Empty-string identity keys, like other erg quota producers,
            # so dashboard slicing never meets null.
            self.assertEqual(row["account_key"], "")
            self.assertEqual(row["subscription_key"], "")

    def test_unknown_tools_ignored(self):
        tools = {r["tool"] for r in self.rows()}
        self.assertEqual(tools, {"claude", "codex", "gemini", "grok"})

    def test_pure_and_deterministic(self):
        source = fixture()
        before = copy.deepcopy(source)
        first = fizeau_quota.events(source, TS)
        second = fizeau_quota.events(source, TS)
        self.assertEqual(first, second)
        self.assertEqual(source, before)

    def test_uid_stable_and_distinct(self):
        rows = self.rows()
        uids = {r["uid"] for r in rows}
        self.assertEqual(len(uids), len(rows))
        again = {r["uid"] for r in self.rows()}
        self.assertEqual(uids, again)

    def test_missing_or_empty_cache_yields_nothing(self):
        self.assertEqual(fizeau_quota.events({}, TS), [])
        self.assertEqual(fizeau_quota.events({"claude": {"windows": []}}, TS), [])
        self.assertEqual(fizeau_quota.events({"claude": {"captured_at": CAPTURED}}, TS), [])

    def test_bad_inputs_rejected(self):
        for bad_ts in (None, 0, -1, "x"):
            with self.assertRaises(ValueError):
                fizeau_quota.events(fixture(), bad_ts)
        for bad_source in ([], "claude-quota.json", None):
            with self.assertRaises(ValueError):
                fizeau_quota.events(bad_source, TS)

    def test_fractional_ts_rejected(self):
        with self.assertRaises(ValueError):
            fizeau_quota.events(fixture(), 0.5)

    def test_ts_beyond_int64_rejected(self):
        with self.assertRaises(ValueError):
            fizeau_quota.events(fixture(), 2**63)


if __name__ == "__main__":
    unittest.main()
