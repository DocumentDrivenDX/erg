"""Shape checks for the golden scorecard fixture; the file only, no hub code."""

import json
import re
import unittest
from pathlib import Path

FIXTURE = Path(__file__).parent / "fixtures" / "hub_scorecard_v1.json"

UUID = r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
SUBAGENT = r"[0-9a-f]{16,40}"
JOB_ID = r"[A-Za-z0-9_.:-]{1,128}"
UID_TAIL = r"[A-Za-z0-9_-]{1,128}"
UID_SESSION_SUFFIX = r"[A-Za-z0-9_.:-]{1,64}"
# TD-002-self-hosted-server.md section 3: exact session shape per agent.
SESSION_SHAPES = {"claude": "(" + UUID + "|" + SUBAGENT + ")", "codex": UUID}

TOP_KEYS = {"price_card", "sessions", "calls", "work", "expected"}
JOB_KEYS = {
    "type",
    "job_id",
    "revision",
    "agent",
    "model",
    "started_at",
    "finished_at",
    "outcome",
    "sessions",
}
REVIEW_KEYS = {"type", "job_id", "round", "revision", "verdict", "reviewed_at"}
PERIOD_KEYS = {"from", "to", "ambiguous_calls", "rows"}
ROW_KEYS = {
    "agent",
    "model",
    "jobs",
    "finished",
    "first_reviewed",
    "passed_first",
    "rework_jobs",
    "rework_rounds",
    "seconds",
    "jobs_without_usage",
    "calls",
    "fresh_in",
    "cache_read",
    "cache_write",
    "out",
    "unpriced_calls",
    "unknown_token_calls",
    "other_model_calls",
    "other_model_jobs",
    "known_cost_low_usd",
    "known_cost_high_usd",
    "cost_low_usd",
    "cost_high_usd",
}


def session_re(tool):
    return re.compile(SESSION_SHAPES[tool])


class HubFixture(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.fixture = json.loads(FIXTURE.read_text())

    def test_parses_with_documented_keys_and_row_lengths(self):
        self.assertEqual(set(self.fixture), TOP_KEYS)
        for row in self.fixture["sessions"]:
            # [machine, tool, session, kind, parent_session]
            self.assertIsInstance(row, list)
            self.assertEqual(len(row), 5)
        for row in self.fixture["calls"]:
            # [machine, tool, uid, ts, session, model, fresh_in, cache_read,
            #  cache_write, out, cache_write_5m, cache_write_1h]
            self.assertIsInstance(row, list)
            self.assertEqual(len(row), 12)
        for record in self.fixture["work"]:
            keys = set(record)
            if record["type"] == "job":
                self.assertEqual(keys, JOB_KEYS)
            elif record["type"] == "review":
                self.assertEqual(keys, REVIEW_KEYS)
            else:
                self.fail("unknown work record type: %r" % record["type"])
        entries = self.fixture["price_card"]["entries"]
        self.assertIsInstance(entries, list)
        self.assertTrue(entries)
        for entry in entries:
            for key in ("model", "as_of", "source", "input", "cache_read", "output", "tiers"):
                self.assertIn(key, entry)
        periods = self.fixture["expected"]
        self.assertEqual(len(periods), 2)
        previous_to = None
        for period in periods:
            self.assertEqual(set(period), PERIOD_KEYS)
            self.assertLess(period["from"], period["to"])
            if previous_to is not None:
                self.assertEqual(period["from"], previous_to)
            previous_to = period["to"]
            for row in period["rows"]:
                self.assertEqual(set(row), ROW_KEYS)

    def test_ids_match_the_server_design_patterns(self):
        jobs_by_id = {}
        for record in self.fixture["work"]:
            self.assertRegex(record["job_id"], "^" + JOB_ID + "$")
            if record["type"] == "job":
                jobs_by_id[record["job_id"]] = record
        seen_sessions = {}
        for machine, tool, session, kind, parent in self.fixture["sessions"]:
            self.assertIn(tool, SESSION_SHAPES)
            self.assertTrue(session_re(tool).fullmatch(session), session)
            if parent != "":
                self.assertTrue(session_re(tool).fullmatch(parent), parent)
            seen_sessions.setdefault(tool, set()).add(session)
        for machine, tool, uid, ts, session, model in [row[:6] for row in self.fixture["calls"]]:
            self.assertIn(tool, SESSION_SHAPES)
            self.assertTrue(session_re(tool).fullmatch(session), session)
            head, sep, tail = uid.partition(":")
            uid_ok = bool(sep) and re.fullmatch(UID_TAIL, tail)
            if not uid_ok:
                # uid may instead be the record's session ID plus a suffix.
                shape = SESSION_SHAPES[tool]
                uid_ok = bool(re.fullmatch("(?:" + shape + "):" + UID_SESSION_SUFFIX, uid))
            self.assertTrue(uid_ok, uid)
        for record in self.fixture["work"]:
            if record["type"] != "job":
                continue
            for listed in record["sessions"]:
                tool = listed["tool"]
                self.assertIn(tool, SESSION_SHAPES)
                self.assertTrue(session_re(tool).fullmatch(listed["session"]), listed["session"])

    def test_every_review_names_an_existing_job(self):
        job_ids = {record["job_id"] for record in self.fixture["work"] if record["type"] == "job"}
        self.assertTrue(job_ids)
        for record in self.fixture["work"]:
            if record["type"] == "review":
                self.assertIn(record["job_id"], job_ids)

    def test_each_row_counts_the_jobs_of_its_period_and_group(self):
        latest = {}
        for record in self.fixture["work"]:
            if record["type"] != "job":
                continue
            current = latest.get(record["job_id"])
            if current is None or record["revision"] > current["revision"]:
                latest[record["job_id"]] = record
        jobs = list(latest.values())
        for period in self.fixture["expected"]:
            counts = {}
            for record in jobs:
                if period["from"] <= record["started_at"] < period["to"]:
                    key = (record["agent"], record["model"])
                    counts[key] = counts.get(key, 0) + 1
            for row in period["rows"]:
                key = (row["agent"], row["model"])
                self.assertEqual(row["jobs"], counts.get(key, 0), key)


if __name__ == "__main__":
    unittest.main()
