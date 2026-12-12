import unittest

from erg import hub_fields, unified

SESSION = "00000000-0000-4000-8000-000000000001"
MACHINE = "fixture-machine"


def observation(event):
    row = unified.normalize(MACHINE, event)
    return dict(zip(("event_id", "machine", "kind", "ts", "payload", "content_hash"), row), seq=9)


class HubFieldsTest(unittest.TestCase):
    def test_allowlist_and_digest(self):
        row = observation(
            dict(
                t="llm",
                uid="x:resp_1",
                ts=42,
                tool="codex",
                session=SESSION,
                model="fixture-model",
                out=17,
                cache_write_5m=None,
                project="planted-project",
                requester="fixture@example.invalid",
                client="/invented/path",
            )
        )
        record = hub_fields.reduce_observation(row)
        self.assertEqual(record["record_id"], row["event_id"])
        self.assertNotEqual(record["body"]["content_hash"], row["content_hash"])
        event = hub_fields.validate_record(record, MACHINE)
        self.assertEqual(
            set(event), {"t", "uid", "ts", "tool", "session", "model", "out", "cache_write_5m"}
        )
        self.assertEqual(unified.normalize(MACHINE, event)[5], record["body"]["content_hash"])

    def test_session_parent_is_cleared_and_title_removed(self):
        row = observation(
            dict(
                t="session",
                uid=f"claude:{SESSION}",
                ts=42,
                tool="claude",
                session=SESSION,
                parent_session="invented-folder",
                title="planted-title",
                cwd="/invented/path",
            )
        )
        record = hub_fields.reduce_observation(row)
        event = hub_fields.validate_record(record, MACHINE)
        self.assertEqual(event["parent_session"], "")
        self.assertNotIn("planted-title", str(record))
        self.assertNotIn("/invented", str(record))

    def test_ineligible_session_fallbacks(self):
        for tool in ("codex", "copilot", "claude"):
            for fallback in ("inventedfolder", "invented-folder.jsonl", "/invented/path"):
                with self.subTest(tool=tool, fallback=fallback):
                    row = observation(
                        dict(
                            t="session",
                            uid=f"{tool}:{fallback}",
                            ts=42,
                            tool=tool,
                            session=fallback,
                        )
                    )
                    with self.assertRaisesRegex(
                        hub_fields.HubError, "unsupported_record"
                    ) as caught:
                        hub_fields.reduce_observation(row)
                    self.assertEqual(
                        caught.exception.reason, "tool" if tool == "copilot" else "session_id"
                    )

    def test_uuid_fallback_and_session_scoped_call_uid_are_allowed(self):
        row = observation(
            dict(
                t="llm",
                uid=f"x:{SESSION}:line:42",
                ts=42,
                tool="codex",
                session=SESSION,
                model="fixture/model",
            )
        )
        event = hub_fields.validate_record(hub_fields.reduce_observation(row), MACHINE)
        self.assertEqual(event["uid"], f"x:{SESSION}:line:42")

    def test_receiver_rejects_extra_fields_and_hash_mismatch(self):
        row = observation(dict(t="llm", uid="x:resp_1", ts=42, tool="codex", session=SESSION))
        record = hub_fields.reduce_observation(row)
        record["body"]["payload"]["project"] = "invented"
        with self.assertRaisesRegex(hub_fields.HubError, "unsupported_record"):
            hub_fields.validate_record(record, MACHINE)
        del record["body"]["payload"]["project"]
        record["body"]["payload"]["out"] = 1
        with self.assertRaisesRegex(hub_fields.HubError, "bad_request"):
            hub_fields.validate_record(record, MACHINE)

    def test_receiver_rejects_other_machine(self):
        row = observation(dict(t="llm", uid="x:resp_1", ts=42, tool="codex", session=SESSION))
        with self.assertRaisesRegex(hub_fields.HubError, "forbidden"):
            hub_fields.validate_record(hub_fields.reduce_observation(row), "other")
