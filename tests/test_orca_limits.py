import copy
import json
import unittest

from erg import orca_limits

TS = 1760000000

# Invented sentinels placed at the real nested paths; none may appear in
# any stored field. Values are synthetic, never from a live account dump.
ACCOUNT_ID = "acct-PRIVATE-SENTINEL"
READING_ACCOUNT_ID = "acct-read-PRIVATE-SENTINEL"
EMAIL = "owner@private.invalid"
BALANCE = "9.99-USD-PRIVATE-SENTINEL"
SPENT = 987654321
GRANT_ID_A = "grant-a-PRIVATE-SENTINEL"
GRANT_ID_B = "grant-b-PRIVATE-SENTINEL"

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


def _window(percent, minutes, resets_ms):
    return {
        "usedPercent": percent,
        "windowMinutes": minutes,
        "resetsAt": resets_ms,
        "resetDescription": None,
    }


def fixture():
    """Synthetic ``result.rateLimits`` object from ``orca account list --json``:
    a dict keyed by provider, with invented values and the real key names."""
    return {
        "claude": {
            "provider": "claude",
            "status": "ok",
            "error": None,
            "planType": "max",
            "updatedAt": TS * 1000,
            "session": _window(12, 300, 1770000000000),
            "weekly": _window(40, 10080, 1770600000000),
            "fableWeekly": _window(7, 10080, 1770600000000),
            "monthly": _window(15, 43200, 1772000000000),
            "extraUsage": {
                "balance": BALANCE,
                "unit": "USD",
                "currencyCode": "USD",
                "enabled": True,
                "disabledReason": None,
                "spent": SPENT,
                "spendLimit": SPENT + 1,
                "spentPercent": 19,
                "resetsAt": None,
            },
            "claudeResetGrants": {
                "grants": [
                    {
                        "id": GRANT_ID_A,
                        "kind": "weekly",
                        "resetsLeft": 2,
                        "endsAt": 1770600000000,
                        "clears": ["seven_day"],
                    },
                    {
                        "id": GRANT_ID_B,
                        "kind": "weekly",
                        "resetsLeft": 2,
                        "endsAt": 1770600000000,
                        "clears": ["seven_day"],
                    },
                ],
                "exhausted": [],
                "nextGrantId": GRANT_ID_A,
            },
            # Claude carries its own aggregate; it must not become a row.
            "rateLimitResetCredits": {"availableCount": 2, "nextExpiresAt": 1770600000000},
            "usageMetadata": {
                "credentialSource": EMAIL,
                "authProvenance": "keychain",
                "attemptedAccount": {
                    "accountId": ACCOUNT_ID,
                    "runtime": "host",
                    "wslDistro": None,
                },
                "readingAccount": {
                    "accountId": READING_ACCOUNT_ID,
                    "runtime": "host",
                    "wslDistro": None,
                },
            },
        },
        "codex": {
            "provider": "codex",
            "status": "ok",
            "error": None,
            "planType": "plus",
            "updatedAt": TS * 1000,
            "session": _window(5, 300, 1770000300000),
            "weekly": _window(20, 10080, 1770600300000),
            "monthly": None,
            "rateLimitResetCredits": {
                "availableCount": 3,
                "totalEarnedCount": 5,
                "nextExpiresAt": 1771200000000,
                "credits": [
                    {
                        "status": "active",
                        "expiresAt": 1771200000000,
                        "grantedAt": 1769000000000,
                    }
                ],
            },
            "usageMetadata": {
                "attemptedAccount": {
                    "accountId": ACCOUNT_ID,
                    "runtime": "host",
                    "wslDistro": None,
                },
                "readingAccount": {
                    "accountId": READING_ACCOUNT_ID,
                    "runtime": "host",
                    "wslDistro": None,
                },
            },
        },
        "antigravity": {
            "provider": "antigravity",
            "status": "ok",
            "error": None,
            "updatedAt": TS * 1000,
            "session": _window(3, 300, 1770000600000),
            "weekly": None,
            "buckets": [
                {
                    "id": "bucket-pro",
                    "name": "gemini-pro",
                    "group": "models",
                    "windowName": "weekly",
                    "usedPercent": 10,
                    "windowMinutes": 10080,
                    "resetsAt": 1770600000000,
                    "resetDescription": None,
                },
                {
                    "id": "bucket-flash",
                    "name": "gemini-flash",
                    "group": "models",
                    "windowName": "daily",
                    "usedPercent": None,
                    "windowMinutes": 1440,
                    "resetsAt": None,
                    "resetDescription": None,
                },
            ],
            "usageMetadata": {
                "source": "settings",
                "attemptedSources": [EMAIL],
                "lastSuccessfulSource": "settings",
                "credentialSource": EMAIL,
                "authProvenance": "env",
            },
        },
        "grok": {
            "provider": "grok",
            "status": "ok",
            "error": None,
            "updatedAt": TS * 1000,
            "session": _window(0, 300, None),
            "weekly": None,
            "usageMetadata": {
                "source": "cli",
                "authProvenance": None,
                "lastSuccessfulSource": "cli",
            },
        },
        "copilot": {
            "provider": "copilot",
            "status": "unavailable",
            "error": "auth required",
            "planType": None,
            "updatedAt": TS * 1000,
            "session": None,
            "weekly": None,
            "monthly": None,
            "buckets": None,
            "usageMetadata": {
                "source": None,
                "lastSuccessfulSource": None,
                "credentialSource": None,
                "authProvenance": None,
                "account": {"id": ACCOUNT_ID, "email": EMAIL},
            },
        },
        "cursor": {
            "provider": "cursor",
            "status": "ok",
            "error": None,
            "updatedAt": TS * 1000,
            "session": _window(7, 300, 1770000900000),
            "weekly": None,
            "usageMetadata": {"failureKind": None, "signedOutAt": None},
        },
        # Keys outside the supported providers, and non-dict entries, are ignored.
        "qwen-router": {
            "provider": "qwen-router",
            "status": "ok",
            "session": _window(99, 300, 1770000900000),
            "weekly": None,
        },
        "minimaxCookieConfigured": False,
        "inactiveClaudeAccounts": [],
    }


class OrcaLimits(unittest.TestCase):
    def rows(self, source=None):
        return orca_limits.events(fixture() if source is None else source, TS)

    def window_rows(self, provider):
        return [
            r for r in self.rows() if r["provider"] == provider and r["window"] != "reset_history"
        ]

    def history_rows(self, provider=None):
        return [
            r
            for r in self.rows()
            if r["window"] == "reset_history" and (provider is None or r["provider"] == provider)
        ]

    def test_named_windows_including_fable_and_monthly(self):
        claude = self.window_rows("claude")
        self.assertEqual(
            sorted(r["window"] for r in claude),
            ["fable_weekly", "monthly", "session", "weekly"],
        )
        by_window = {r["window"]: r for r in claude}
        self.assertEqual(by_window["fable_weekly"]["used_percent"], 7)
        self.assertEqual(by_window["fable_weekly"]["window_minutes"], 10080)
        self.assertEqual(by_window["fable_weekly"]["resets_at"], 1770600000)
        self.assertEqual(by_window["monthly"]["used_percent"], 15)
        self.assertEqual(by_window["monthly"]["window_minutes"], 43200)
        self.assertEqual(by_window["monthly"]["resets_at"], 1772000000)
        for row in claude:
            self.assertEqual(row["event"], "snapshot")
            self.assertEqual(row["provenance"], "orca_account_list")
            self.assertEqual(row["limit_id"], "claude")
            self.assertEqual(row["plan"], "max")

    def test_two_buckets(self):
        buckets = [r for r in self.window_rows("antigravity") if r["window"] != "session"]
        self.assertEqual([r["window"] for r in buckets], ["gemini-pro", "gemini-flash"])
        self.assertEqual(buckets[0]["used_percent"], 10)
        self.assertEqual(buckets[0]["window_minutes"], 10080)
        self.assertEqual(buckets[0]["resets_at"], 1770600000)
        # A missing percentage stays null, never a zero.
        self.assertIsNone(buckets[1]["used_percent"])
        self.assertIsNone(buckets[1]["resets_at"])

    def test_identical_grants_get_distinct_uids(self):
        grants = self.history_rows("claude")
        self.assertEqual(len(grants), 2)
        self.assertNotEqual(grants[0]["uid"], grants[1]["uid"])
        for grant in grants:
            self.assertEqual(grant["event"], "reset_credit_granted")
            self.assertEqual(grant["limit_id"], "weekly")
            self.assertEqual(grant["reset_credits_available"], 2)
            # occurred_at sits at the grant's end, in Unix seconds.
            self.assertEqual(grant["occurred_at"], 1770600000)
            self.assertEqual(grant["provenance"], "orca_account_list")

    def test_codex_credit_row(self):
        codex = self.history_rows("codex")
        self.assertEqual(len(codex), 1)
        self.assertEqual(codex[0]["event"], "reset_credit_granted")
        self.assertEqual(codex[0]["limit_id"], "codex")
        self.assertEqual(codex[0]["reset_credits_available"], 3)
        self.assertEqual(codex[0]["occurred_at"], 1771200000)
        # Claude's own aggregate must not add a row beyond its grants.
        self.assertEqual(len(self.history_rows("claude")), 2)

    def test_codex_credit_covered_by_grant_is_skipped(self):
        doc = {
            "claude": {
                "provider": "claude",
                "status": "ok",
                "claudeResetGrants": {
                    "grants": [
                        {"id": "g1", "kind": "weekly", "resetsLeft": 3, "endsAt": 1770600000000}
                    ]
                },
            },
            "codex": {
                "provider": "codex",
                "status": "ok",
                "rateLimitResetCredits": {
                    "availableCount": 3,
                    "nextExpiresAt": 1770600000000,
                },
            },
        }
        history = [r for r in self.rows(doc) if r["window"] == "reset_history"]
        self.assertEqual(
            [(r["provider"], r["reset_credits_available"]) for r in history], [("claude", 3)]
        )

    def test_missing_window_and_unread(self):
        grok = self.window_rows("grok")
        self.assertEqual([r["window"] for r in grok], ["session"])
        copilot = [r for r in self.rows() if r["provider"] == "copilot"]
        self.assertEqual(len(copilot), 1)
        self.assertEqual(copilot[0]["event"], "unread")
        self.assertIsNone(copilot[0]["used_percent"])
        self.assertIsNone(copilot[0]["window_minutes"])
        self.assertIsNone(copilot[0]["window"])

    def test_no_identity_or_money_stored(self):
        stored = json.dumps(self.rows())
        for secret in (
            ACCOUNT_ID,
            READING_ACCOUNT_ID,
            EMAIL,
            BALANCE,
            str(SPENT),
            GRANT_ID_A,
            GRANT_ID_B,
        ):
            self.assertNotIn(secret, stored)
        for row in self.rows():
            self.assertTrue(set(row) <= ALLOWED_KEYS, sorted(set(row) - ALLOWED_KEYS))
            # Empty-string identity keys, like other erg quota producers,
            # so dashboard slicing never meets null.
            self.assertEqual(row["account_key"], "")
            self.assertEqual(row["subscription_key"], "")

    def test_unsupported_keys_yield_nothing(self):
        providers = {r["provider"] for r in self.rows()}
        self.assertEqual(providers, {"claude", "codex", "antigravity", "grok", "copilot", "cursor"})
        self.assertNotIn("qwen-router", providers)

    def test_pure_and_deterministic(self):
        source = fixture()
        before = copy.deepcopy(source)
        first = orca_limits.events(source, TS)
        second = orca_limits.events(source, TS)
        self.assertEqual(first, second)
        self.assertEqual(source, before)

    def test_out_of_range_readings_stay_unknown(self):
        window = _window(-5, 0, 10**16)
        (row,) = orca_limits.events({"codex": {"weekly": window}}, TS)
        for field in ("used_percent", "window_minutes", "resets_at"):
            self.assertIsNone(row[field], field)

    def test_bad_inputs_rejected(self):
        for bad_ts in (None, 0, -1, "x"):
            with self.assertRaises(ValueError):
                orca_limits.events(fixture(), bad_ts)
        for bad_source in ([], "rateLimits", None):
            with self.assertRaises(ValueError):
                orca_limits.events(bad_source, TS)


if __name__ == "__main__":
    unittest.main()
