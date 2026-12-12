import unittest

from erg import hub_fields, unified

SESSION = "00000000-0000-4000-8000-000000000001"
MACHINE = "00000000-0000-4000-8000-000000000011"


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
        record = hub_fields.reduce_observation(row, MACHINE)
        self.assertNotEqual(record["record_id"], row["event_id"])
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
        record = hub_fields.reduce_observation(row, MACHINE)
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
                        hub_fields.reduce_observation(row, MACHINE)
                    self.assertEqual(
                        caught.exception.reason, "tool" if tool == "copilot" else "session_id"
                    )

    def test_session_scoped_call_id_is_hashed_without_leaking_a_filename(self):
        row = observation(
            dict(
                t="llm",
                uid=f"x:{SESSION}:invented-project.py",
                ts=42,
                tool="codex",
                session=SESSION,
                model="fixture/model",
            )
        )
        event = hub_fields.validate_record(hub_fields.reduce_observation(row, MACHINE), MACHINE)
        self.assertRegex(event["uid"], r"^x:sha256:[0-9a-f]{64}$")
        self.assertNotIn("invented-project", str(event))

    def test_receiver_rejects_extra_fields_and_hash_mismatch(self):
        row = observation(dict(t="llm", uid="x:resp_1", ts=42, tool="codex", session=SESSION))
        record = hub_fields.reduce_observation(row, MACHINE)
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
            hub_fields.validate_record(hub_fields.reduce_observation(row, MACHINE), "other")

    def test_remote_identity_is_random_uuid4(self):
        first, second = hub_fields.new_machine_id(), hub_fields.new_machine_id()
        self.assertNotEqual(first, second)
        self.assertRegex(first, hub_fields.MACHINE_ID)
        self.assertRegex(second, hub_fields.MACHINE_ID)

    def test_receiver_uses_other_when_a_call_model_is_absent(self):
        row = observation(dict(t="llm", uid="x:resp_1", ts=42, tool="codex", session=SESSION))
        record = hub_fields.reduce_observation(row, MACHINE)
        payload = record["body"]["payload"]
        del payload["model"]
        record["body"]["content_hash"] = unified.normalize(MACHINE, dict(payload, t="llm"))[5]
        self.assertEqual(hub_fields.validate_record(record, MACHINE)["model"], "other")

    def test_receiver_rejects_private_fields_even_with_valid_hashes(self):
        row = observation(dict(t="llm", uid="x:resp_1", ts=42, tool="codex", session=SESSION))
        for field, value, reason in (
            ("uid", "x:invented-person-project", "uid"),
            ("uid", "c:00000000-0000-4000-8000-000000000012", "uid"),
            ("model", "person@example.invalid", "field_value"),
            ("model", "openai:gpt-5.5", "field_value"),
        ):
            with self.subTest(field=field, value=value):
                record = hub_fields.reduce_observation(row, MACHINE)
                body = record["body"]
                body["payload"][field] = value
                normalized = unified.normalize(MACHINE, dict(body["payload"], t="llm"))
                record["record_id"], body["content_hash"] = normalized[0], normalized[5]
                with self.assertRaises(hub_fields.HubError) as caught:
                    hub_fields.validate_record(record, MACHINE)
                self.assertEqual((caught.exception.status, caught.exception.reason), (422, reason))

    def test_sender_and_receiver_reject_matching_nonrandom_computer_ids(self):
        row = observation(dict(t="llm", uid="x:resp_1", ts=42, tool="codex", session=SESSION))
        for machine in ("invented-hostname", "00000000-0000-1000-8000-000000000011"):
            with self.subTest(machine=machine):
                with self.assertRaisesRegex(hub_fields.HubError, "bad_request"):
                    hub_fields.reduce_observation(row, machine)
                record = hub_fields.reduce_observation(row, MACHINE)
                body = record["body"]
                body["machine"] = machine
                normalized = unified.normalize(machine, dict(body["payload"], t="llm"))
                record["record_id"], body["content_hash"] = normalized[0], normalized[5]
                with self.assertRaisesRegex(hub_fields.HubError, "forbidden"):
                    hub_fields.validate_record(record, machine)
