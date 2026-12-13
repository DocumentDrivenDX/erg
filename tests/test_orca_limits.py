import copy
import json
import unittest

from erg import orca_limits

TS = 1760000000

# Invented sentinels: none of these may appear in any stored field.
ACCOUNT_ID = "acct-PRIVATE-SENTINEL"
EMAIL = "owner@private.invalid"
TOKEN = "tok-PRIVATE-SENTINEL"
BALANCE = "9.99-USD-PRIVATE-SENTINEL"
PACE = "pace-PRIVATE-SENTINEL"
GRANT_ID = "grant-PRIVATE-SENTINEL"

ALLOWED_KEYS = {
    "t",
    "uid",
    "ts",
    "tool",
    "session",
    "installation",
    "provider",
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
    """Synthetic Orca account-list document; no live command, no real accounts."""
    return {
        "accounts": [
            {
                "accountId": ACCOUNT_ID,
                "email": EMAIL,
                "active": True,
                "rateLimits": {
                    "provider": "claude",
                    "status": "ok",
                    "planType": "max",
                    "token": TOKEN,
                    "session": {
                        "usedPercent": 12,
                        "windowMinutes": 300,
                        "resetsAt": 1770000000000,
                        "resetDescription": None,
                    },
                    "weekly": {
                        "usedPercent": 40,
                        "windowMinutes": 10080,
                        "resetsAt": 1770600000000,
                        "resetDescription": None,
                    },
                    "fableWeekly": None,
                    "monthly": None,
                    "claudeResetGrants": {
                        "grants": [
                            {
                                "id": GRANT_ID,
                                "kind": "weekly",
                                "resetsLeft": 2,
                                "endsAt": 1770600000000,
                            }
                        ]
                    },
                },
            },
            {
                "accountId": ACCOUNT_ID + "-2",
                "rateLimits": {
                    "provider": "codex",
                    "status": "ok",
                    "planType": "plus",
                    "session": {
                        "usedPercent": 5,
                        "windowMinutes": 300,
                        "resetsAt": 1770000300000,
                        "resetDescription": None,
                    },
                    "weekly": None,
                    "rateLimitResetCredits": {
                        "availableCount": 3,
                        "nextExpiresAt": 1771200000000,
                    },
                },
            },
            {
                "rateLimits": {
                    "provider": "antigravity",
                    "status": "ok",
                    "buckets": [
                        {
                            "name": "gemini-pro",
                            "usedPercent": 10,
                            "windowMinutes": 10080,
                            "resetsAt": 1770600000000,
                            "resetDescription": None,
                        },
                        {
                            "name": "gemini-flash",
                            "usedPercent": None,
                            "windowMinutes": 10080,
                            "resetsAt": None,
                            "resetDescription": None,
                        },
                    ],
                },
            },
            {
                "rateLimits": {
                    "provider": "grok",
                    "status": "ok",
                    "session": {
                        "usedPercent": 0,
                        "windowMinutes": 300,
                        "resetsAt": None,
                        "resetDescription": None,
                    },
                    "weekly": None,
                },
            },
            {
                "rateLimits": {
                    "provider": "copilot",
                    "status": "error",
                    "error": "auth required",
                    "session": None,
                    "weekly": None,
                },
            },
            {
                "rateLimits": {
                    "provider": "cursor",
                    "status": "ok",
                    "session": {
                        "usedPercent": 7,
                        "windowMinutes": 300,
                        "resetsAt": 1770000600000,
                        "resetDescription": None,
                    },
                    "extraUsage": {"balance": BALANCE},
                    "pace": PACE,
                },
            },
            {
                "rateLimits": {
                    "provider": "qwen-router",
                    "status": "ok",
                    "session": {
                        "usedPercent": 99,
                        "windowMinutes": 300,
                        "resetsAt": 1770000600000,
                        "resetDescription": None,
                    },
                },
            },
        ]
    }


class OrcaLimits(unittest.TestCase):
    def rows(self, source=None):
        return orca_limits.events(fixture() if source is None else source, TS)

    def window_rows(self, provider):
        return [
            r for r in self.rows() if r["provider"] == provider and r["window"] != "reset_history"
        ]

    def test_two_buckets(self):
        buckets = self.window_rows("antigravity")
        self.assertEqual([r["window"] for r in buckets], ["gemini-pro", "gemini-flash"])
        self.assertEqual(buckets[0]["used_percent"], 10)
        self.assertEqual(buckets[0]["window_minutes"], 10080)
        self.assertEqual(buckets[0]["resets_at"], 1770600000)
        # A missing percentage stays null, never a zero.
        self.assertIsNone(buckets[1]["used_percent"])
        self.assertIsNone(buckets[1]["resets_at"])
        for row in buckets:
            self.assertEqual(row["event"], "snapshot")
            self.assertEqual(row["provenance"], "orca_account_list")
            self.assertEqual(row["limit_id"], "antigravity")

    def test_one_grant(self):
        history = [r for r in self.rows() if r["window"] == "reset_history"]
        claude = [r for r in history if r["provider"] == "claude"]
        self.assertEqual(len(claude), 1)
        grant = claude[0]
        self.assertEqual(grant["event"], "reset_credit_granted")
        self.assertEqual(grant["limit_id"], "weekly")
        self.assertEqual(grant["reset_credits_available"], 2)
        # occurred_at sits at the grant's end, in Unix seconds.
        self.assertEqual(grant["occurred_at"], 1770600000)
        self.assertEqual(grant["provenance"], "orca_account_list")
        stored = json.dumps(self.rows())
        self.assertNotIn(GRANT_ID, stored)

    def test_missing_window_and_unread(self):
        grok = self.window_rows("grok")
        self.assertEqual([r["window"] for r in grok], ["session"])
        copilot = [r for r in self.rows() if r["provider"] == "copilot"]
        self.assertEqual(len(copilot), 1)
        self.assertEqual(copilot[0]["event"], "unread")
        self.assertIsNone(copilot[0]["used_percent"])
        self.assertIsNone(copilot[0]["window_minutes"])
        self.assertIsNone(copilot[0]["window"])
        # Claude fable weekly and monthly are null: no rows for them.
        claude = self.window_rows("claude")
        self.assertEqual(sorted(r["window"] for r in claude), ["session", "weekly"])

    def test_no_identity_or_money_stored(self):
        stored = json.dumps(self.rows())
        for secret in (ACCOUNT_ID, EMAIL, TOKEN, BALANCE, PACE, GRANT_ID):
            self.assertNotIn(secret, stored)
        for row in self.rows():
            self.assertTrue(set(row) <= ALLOWED_KEYS, sorted(set(row) - ALLOWED_KEYS))
            self.assertNotIn("account_key", row)
            self.assertNotIn("email", row)

    def test_codex_credit_row(self):
        history = [r for r in self.rows() if r["window"] == "reset_history"]
        codex = [r for r in history if r["provider"] == "codex"]
        self.assertEqual(len(codex), 1)
        self.assertEqual(codex[0]["event"], "reset_credit_granted")
        self.assertEqual(codex[0]["limit_id"], "codex")
        self.assertEqual(codex[0]["reset_credits_available"], 3)
        self.assertEqual(codex[0]["occurred_at"], 1771200000)

    def test_codex_credit_already_a_grant_is_not_duplicated(self):
        doc = {
            "accounts": [
                {
                    "rateLimits": {
                        "provider": "claude",
                        "status": "ok",
                        "claudeResetGrants": {
                            "grants": [
                                {
                                    "id": "g1",
                                    "kind": "weekly",
                                    "resetsLeft": 3,
                                    "endsAt": 1770600000000,
                                }
                            ]
                        },
                    }
                },
                {
                    "rateLimits": {
                        "provider": "codex",
                        "status": "ok",
                        "rateLimitResetCredits": {
                            "availableCount": 3,
                            "nextExpiresAt": 1770600000000,
                        },
                    }
                },
            ]
        }
        history = [r for r in self.rows(doc) if r["window"] == "reset_history"]
        self.assertEqual(
            [(r["provider"], r["reset_credits_available"]) for r in history], [("claude", 3)]
        )

    def test_unsupported_provider_yields_nothing(self):
        providers = {r["provider"] for r in self.rows()}
        self.assertNotIn("qwen-router", providers)
        self.assertEqual(providers, {"claude", "codex", "antigravity", "grok", "copilot", "cursor"})

    def test_pure_and_deterministic(self):
        source = fixture()
        before = copy.deepcopy(source)
        first = orca_limits.events(source, TS)
        second = orca_limits.events(source, TS)
        self.assertEqual(first, second)
        self.assertEqual(source, before)

    def test_bad_timestamp_rejected(self):
        for bad in (None, 0, -1, "x"):
            with self.assertRaises(ValueError):
                orca_limits.events(fixture(), bad)


if __name__ == "__main__":
    unittest.main()
