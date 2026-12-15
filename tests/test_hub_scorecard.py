import json
import os
import tempfile
import unittest
from collections import defaultdict
from pathlib import Path
from unittest.mock import patch

from test_hub_fixture import FIXTURE
from test_hub_hybrid_ingest import FakeClickHouse
from test_hub_store import SESSION, TS, accept, batch, call, job, setup_hub, wire_machine

from erg import (
    delivery_protocol,
    hub_clickhouse,
    hub_fields,
    hub_hybrid,
    hub_meta,
    hub_prices,
    hub_scorecard,
    hub_store,
)


class HubScorecardTest(unittest.TestCase):
    def setUp(self):
        setup_hub(self)

    def setUp_fixture(self):
        fixture = json.loads(FIXTURE.read_text())
        public = hub_fields.public_models() | {"fixture-a", "fixture-b", "fixture-unpriced"}
        models = patch.object(hub_fields, "public_models", return_value=public)
        models.start()
        self.addCleanup(models.stop)
        ledger = self.path.with_name("prices.json")
        ledger.write_text(json.dumps(fixture["price_card"]))
        env = patch.dict(os.environ, ERG_PRICE_LEDGER=str(ledger))
        env.start()
        self.addCleanup(env.stop)
        events = defaultdict(list)
        for machine, tool, session, kind, parent in fixture["sessions"]:
            events[machine].append(
                dict(
                    t="session",
                    uid=f"{tool}:{session}",
                    ts=TS,
                    last_ts=TS,
                    tool=tool,
                    session=session,
                    kind=kind,
                    parent_session=parent,
                    usage_status="observed",
                )
            )
        fields = (
            "tool",
            "uid",
            "ts",
            "session",
            "model",
            "fresh_in",
            "cache_read",
            "cache_write",
            "out",
            "cache_write_5m",
            "cache_write_1h",
        )
        for machine, *values in fixture["calls"]:
            events[machine].append(dict(zip(fields, values), t="llm", kind="main", reasoning=0))
        batches = {machine: batch(rows, machine=machine) for machine, rows in events.items()}
        for machine, raw in batches.items():
            accept(self.db, raw, machine=machine)
        fixture["work"] = [
            dict(record, job_id=hub_fields.opaque_id(record["job_id"]))
            for record in fixture["work"]
        ]
        return fixture, batches

    def assert_periods(self, fixture):
        for expected in fixture["expected"]:
            with self.subTest(start=expected["from"]):
                self.assertEqual(
                    hub_scorecard.scorecard(self.db, expected["from"], expected["to"]), expected
                )

    def test_fixture_exact_results(self):
        fixture, _ = self.setUp_fixture()
        hub_store.accept_work(self.db, fixture["work"])
        self.assert_periods(fixture)

    def test_fixture_replay_is_idempotent(self):
        fixture, batches = self.setUp_fixture()
        hub_store.accept_work(self.db, fixture["work"])
        hub_store.accept_work(self.db, fixture["work"])
        for machine, raw in batches.items():
            accept(self.db, raw, machine=machine)
        self.assert_periods(fixture)

    def test_fixture_reverse_order(self):
        fixture, _ = self.setUp_fixture()
        hub_store.accept_work(self.db, fixture["work"][::-1])
        self.assert_periods(fixture)

    def test_totals_survive_deletion(self):
        """Check 5: at 101 days both scorecards stand and every stored call is gone."""
        fixture, _ = self.setUp_fixture()
        hub_store.accept_work(self.db, fixture["work"])
        hub_store.close_expired(self.db, 1804809600)
        self.assert_periods(fixture)
        self.assertEqual(self.db.execute("SELECT count(*) FROM calls").fetchone()[0], 0)

    def test_fixture_empty_period(self):
        fixture, _ = self.setUp_fixture()
        hub_store.accept_work(self.db, fixture["work"])
        self.assertEqual(
            hub_scorecard.scorecard(self.db, 1796256000, 1796342400),
            {"from": 1796256000, "to": 1796342400, "ambiguous_calls": 0, "rows": []},
        )

    def test_competing_job_outside_period_still_owns_its_calls(self):
        accept(self.db, batch([call()]))
        hub_store.accept_work(
            self.db, [job("j1"), job("j2", started_at=TS + 10, finished_at=TS + 20)]
        )
        result = hub_scorecard.scorecard(self.db, TS + 10, TS + 20)
        self.assertEqual(result["ambiguous_calls"], 0)
        self.assertEqual(result["rows"][0]["jobs_without_usage"], 1)

    def test_conflicting_parents_unlink_a_child(self):
        child = "00000000-0000-4000-8000-000000000002"
        other_parent = "00000000-0000-4000-8000-000000000003"
        event = dict(
            t="session",
            uid=f"codex:{child}",
            ts=TS,
            tool="codex",
            session=child,
            parent_session=SESSION,
        )
        accept(self.db, batch([event, dict(call(), session=child)]))
        accept(self.db, batch([dict(event, parent_session=other_parent)], machine="B"), machine="B")
        hub_store.accept_work(self.db, [job()])
        self.assertEqual(hub_scorecard.scorecard(self.db, TS, TS + 1)["rows"][0]["calls"], 0)

    def test_missing_and_null_tokens_make_a_row_incomplete(self):
        priced = dict(call(), model="gpt-5.5", fresh_in=1000)
        missing = dict(priced, uid="x:resp_2", usage_kind="unknown")
        del missing["fresh_in"]
        null = dict(priced, uid="x:resp_3", out=None)
        price_path = self.path.with_name("unknown-test-prices.json")
        price_path.write_text(
            json.dumps(
                dict(
                    entries=[
                        dict(
                            model="gpt-5.5",
                            as_of="2026-01-01",
                            source="fixture",
                            input=1,
                            cache_read=0,
                            output=1,
                        )
                    ]
                )
            )
        )
        with patch.dict(os.environ, ERG_PRICE_LEDGER=str(price_path)):
            accept(self.db, batch([missing, null]))
            hub_store.accept_work(self.db, [job()])
            (row,) = hub_scorecard.scorecard(self.db, TS, TS + 1)["rows"]
            self.assertEqual(
                (row["calls"], row["unknown_token_calls"], row["unpriced_calls"]), (2, 2, 2)
            )
            self.assertTrue(
                all(
                    row[key] is None
                    for key in ("fresh_in", "out", "known_cost_low_usd", "cost_high_usd")
                )
            )
            accept(self.db, batch([priced], first=3, revision=3))
            (row,) = hub_scorecard.scorecard(self.db, TS, TS + 1)["rows"]
            self.assertIsNone(row["fresh_in"])
            self.assertIsNone(row["cost_high_usd"])
            self.assertGreater(row["known_cost_low_usd"], 0)

    def test_private_models_are_reduced_before_storage_and_counted(self):
        models = [
            "x@example.invalid",
            "home/fixture/model.gguf",
            "123456789012",
            "private-project",
            "openai:openai:gpt-5.5",
        ]
        for index, model in enumerate(models, 1):
            record = batch([dict(call(uid=f"x:resp_{index}"), model=model)], first=index)
            self.assertNotIn(model, record.decode())
            accept(self.db, record)
        hub_store.accept_work(self.db, [job(model="private-project")])
        self.assertEqual(self.db.execute("SELECT name FROM models").fetchall(), [("other",)])
        self.assertNotIn(
            "private-project", self.db.execute("SELECT record FROM hub_jobs").fetchone()[0]
        )
        (row,) = hub_scorecard.scorecard(self.db, TS, TS + 1)["rows"]
        self.assertEqual(
            (row["model"], row["other_model_calls"], row["other_model_jobs"]), ("other", 5, 1)
        )
        self.assertEqual(hub_fields.reduce_model("openai:gpt-5.5"), "gpt-5.5")

    def test_listed_copy_wins_and_different_listed_copies_are_ambiguous(self):
        other = "00000000-0000-4000-8000-000000000002"
        accept(self.db, batch([call(out=3)], machine="B"), machine="B")
        accept(self.db, batch([dict(call(out=99), session=other)]))
        hub_store.accept_work(self.db, [job()])
        result = hub_scorecard.scorecard(self.db, TS, TS + 1)
        self.assertEqual((result["rows"][0]["calls"], result["rows"][0]["out"]), (1, 3))
        hub_store.accept_work(self.db, [job("j2", sessions=[dict(tool="codex", session=other)])])
        result = hub_scorecard.scorecard(self.db, TS, TS + 1)
        self.assertEqual((result["ambiguous_calls"], result["rows"][0]["calls"]), (1, 0))

    def test_review_price_stays_when_the_parent_changes(self):
        child = "00000000-0000-4000-8000-000000000002"
        price_card = dict(
            reviewer_valuation="observed_parent_model_range.v1",
            entries=[
                dict(
                    model="gpt-5.5",
                    as_of="2026-01-01",
                    source="fixture",
                    input=1,
                    cache_read=0,
                    output=1,
                )
            ],
        )
        price_path = self.path.with_name("review-prices.json")
        price_path.write_text(json.dumps(price_card))
        session = dict(
            t="session",
            uid=f"codex:{child}",
            ts=TS,
            tool="codex",
            session=child,
            parent_session=SESSION,
        )
        parent_call = dict(call(uid="x:parent"), model="gpt-5.5")
        review_call = dict(
            call(), model="codex-auto-review", session=child, fresh_in=1_000_000, out=0
        )
        with patch.dict(os.environ, ERG_PRICE_LEDGER=str(price_path)):
            accept(self.db, batch([session, review_call]))
            accept(self.db, batch([parent_call], first=3, revision=3))
            hub_store.accept_work(self.db, [job(sessions=[dict(tool="codex", session=child)])])
            before = hub_scorecard.scorecard(self.db, TS, TS + 1)
            self.assertEqual(before["rows"][0]["cost_low_usd"], 1.0)
            accept(self.db, batch([dict(parent_call, model="other")], first=4, revision=4))
            self.assertEqual(self.db.execute("SELECT count(*) FROM review_prices").fetchone()[0], 1)
            self.assertEqual(hub_scorecard.scorecard(self.db, TS, TS + 1), before)

    def test_scorecard_uses_one_snapshot_while_usage_is_committed(self):
        from contextlib import closing

        hub_store.accept_work(self.db, [job()])
        linked_sessions = hub_scorecard._linked_sessions

        def commit_usage(*args):
            with closing(hub_store.connect(self.path)) as writer:
                accept(writer, batch([call()]))
            return linked_sessions(*args)

        with patch.object(hub_scorecard, "_linked_sessions", side_effect=commit_usage):
            result = hub_scorecard.scorecard(self.db, TS, TS + 1)
        self.assertEqual(result["rows"][0]["calls"], 0)
        self.assertEqual(hub_scorecard.scorecard(self.db, TS, TS + 1)["rows"][0]["calls"], 1)

    def test_grandchild_inherits_nearest_listed_session(self):
        child = "00000000-0000-4000-8000-000000000002"
        grandchild = "00000000-0000-4000-8000-000000000003"
        sessions = [
            dict(
                t="session",
                uid=f"codex:{session}",
                ts=TS,
                tool="codex",
                session=session,
                parent_session=parent,
            )
            for session, parent in ((child, SESSION), (grandchild, child))
        ]
        accept(self.db, batch([*sessions, dict(call(), session=grandchild)]))
        hub_store.accept_work(self.db, [job()])
        before = hub_scorecard.scorecard(self.db, TS, TS + 1)
        self.assertEqual((before["rows"][0]["calls"], before["rows"][0]["out"]), (1, 10))
        hub_store.accept_work(
            self.db, [job("child", model="gpt-5.5", sessions=[dict(tool="codex", session=child)])]
        )
        after = hub_scorecard.scorecard(self.db, TS, TS + 1)
        rows = {row["model"]: row for row in after["rows"]}
        self.assertEqual((rows["other"]["calls"], rows["gpt-5.5"]["out"]), (0, 10))

    def test_directly_listed_copy_wins_over_inherited_copy(self):
        child = "00000000-0000-4000-8000-000000000002"
        parent = "00000000-0000-4000-8000-000000000003"
        session = dict(
            t="session",
            uid=f"codex:{child}",
            ts=TS,
            tool="codex",
            session=child,
            parent_session=parent,
        )
        accept(self.db, batch([call(out=3), session]))
        accept(self.db, batch([dict(call(out=99), session=child)], machine="B"), machine="B")
        hub_store.accept_work(
            self.db,
            [
                job(),
                job("parent", model="gpt-5.5", sessions=[dict(tool="codex", session=parent)]),
            ],
        )
        result = hub_scorecard.scorecard(self.db, TS, TS + 1)
        rows = {row["model"]: row for row in result["rows"]}
        self.assertEqual(
            (result["ambiguous_calls"], rows["other"]["out"], rows["gpt-5.5"]["calls"]), (0, 3, 0)
        )

    def test_review_price_waits_for_own_parent_and_refreshes_after_correction(self):
        child = "00000000-0000-4000-8000-000000000002"
        unrelated_child = "00000000-0000-4000-8000-000000000003"
        unrelated_parent = "00000000-0000-4000-8000-000000000004"
        price_path = self.path.with_name("two-parent-prices.json")
        price_path.write_text(
            json.dumps(
                dict(
                    reviewer_valuation="observed_parent_model_range.v1",
                    entries=[
                        dict(
                            model=model,
                            as_of="2026-01-01",
                            source="fixture",
                            input=price,
                            cache_read=0,
                            output=0,
                        )
                        for model, price in (("gpt-5.5", 1), ("gpt-5.4", 10))
                    ],
                )
            )
        )

        def session(child_id, parent_id):
            return dict(
                t="session",
                uid=f"codex:{child_id}",
                ts=TS,
                tool="codex",
                session=child_id,
                parent_session=parent_id,
            )

        def reviewer(uid, child_id):
            return dict(
                call(uid), model="codex-auto-review", session=child_id, fresh_in=1_000_000, out=0
            )

        def saved_prices():
            return sorted(
                float(low) / 1e6 for (low,) in self.db.execute("SELECT low FROM review_prices")
            )

        target = reviewer("x:target-review", child)
        parent_call = dict(call("x:target-parent"), model="gpt-5.5")
        with patch.dict(os.environ, ERG_PRICE_LEDGER=str(price_path)):
            accept(
                self.db,
                batch(
                    [
                        session(unrelated_child, unrelated_parent),
                        dict(call("x:unrelated-parent"), session=unrelated_parent, model="gpt-5.4"),
                        reviewer("x:unrelated-review", unrelated_child),
                        session(child, SESSION),
                        target,
                    ]
                ),
            )
            self.assertEqual(saved_prices(), [10.0])
            accept(self.db, batch([parent_call], first=6, revision=6))
            self.assertEqual(saved_prices(), [1.0, 10.0])
            hub_store.accept_work(self.db, [job(sessions=[dict(tool="codex", session=child)])])
            self.assertEqual(
                hub_scorecard.scorecard(self.db, TS, TS + 1)["rows"][0]["cost_low_usd"], 1.0
            )
            accept(self.db, batch([dict(target, fresh_in=2_000_000)], first=7, revision=7))
            self.assertEqual(saved_prices(), [2.0, 10.0])
            self.assertEqual(
                hub_scorecard.scorecard(self.db, TS, TS + 1)["rows"][0]["cost_low_usd"], 2.0
            )

            # The same parent observed before its review produces the same saved price.
            accept(
                self.db,
                batch(
                    [session(child, SESSION), dict(parent_call, uid="x:second-parent")], machine="B"
                ),
                machine="B",
            )
            accept(
                self.db,
                batch([dict(target, uid="x:second-review")], machine="B", first=3, revision=3),
                machine="B",
            )
            self.assertEqual(saved_prices(), [1.0, 2.0, 10.0])

    def test_other_model_remains_unpriced_with_a_custom_rate(self):
        price_path = self.path.with_name("other-price.json")
        price_path.write_text(
            json.dumps(
                dict(
                    entries=[
                        dict(
                            model="other",
                            as_of="2026-01-01",
                            source="fixture",
                            input=1,
                            cache_read=0,
                            output=1,
                        ),
                    ]
                )
            )
        )
        with patch.dict(os.environ, ERG_PRICE_LEDGER=str(price_path)):
            accept(self.db, batch([call()]))
            hub_store.accept_work(self.db, [job()])
            (row,) = hub_scorecard.scorecard(self.db, TS, TS + 1)["rows"]
        self.assertEqual((row["other_model_calls"], row["unpriced_calls"]), (1, 1))
        self.assertIsNone(row["cost_low_usd"])

    def test_chunked_bulk_queries_cover_more_than_five_hundred_sessions(self):
        sessions = [hub_fields.new_machine_id() for _ in range(505)]
        child = hub_fields.new_machine_id()
        shared = hub_fields.new_machine_id()
        events = [dict(call(f"x:chunk-{i}", out=2), session=s) for i, s in enumerate(sessions)]
        events.extend(dict(call(f"x:shared-{i}", out=1), session=shared) for i in range(505))
        events.append(
            dict(
                t="session",
                uid=f"codex:{child}",
                ts=TS,
                tool="codex",
                session=child,
                parent_session=sessions[-1],
            )
        )
        events.append(dict(call("x:chunk-child", out=5), session=child))
        for start in range(0, len(events), 500):
            chunk = events[start : start + 500]
            accept(self.db, batch(chunk, first=start + 1))
        jobs = [
            job(
                hub_fields.opaque_id(f"job-{i}"),
                sessions=[dict(tool="codex", session=s)],
            )
            for i, s in enumerate(sessions)
        ]
        jobs.extend(
            [
                job(
                    hub_fields.opaque_id("shared-early"),
                    started_at=TS,
                    finished_at=TS + 10,
                    sessions=[dict(tool="codex", session=shared)],
                ),
                job(
                    hub_fields.opaque_id("shared-late"),
                    started_at=TS + 20,
                    finished_at=TS + 30,
                    sessions=[dict(tool="codex", session=shared)],
                ),
            ]
        )
        for start in range(0, len(jobs), 500):
            hub_store.accept_work(self.db, jobs[start : start + 500])
        (row,) = hub_scorecard.scorecard(self.db, TS, TS + 1)["rows"]
        self.assertEqual(
            (row["jobs"], row["calls"], row["out"]), (506, 505 + 1 + 505, 505 * 2 + 5 + 505)
        )


class ScorecardClickHouse(FakeClickHouse):
    """FINAL fake that answers the scorecard's grouped and row-level reads."""

    def query_calls(self, where_sql, *, include_deleted=False):
        if where_sql.startswith("/*erg-copies "):
            payload = _comment_payload(where_sql, "/*erg-copies ")
            final = self._final_rows(include_deleted=include_deleted)
            wanted = set(payload["sessions"])
            keys = {
                row.call_key
                for row in final
                if row.session in wanted and (not payload["apart"] or row.apart == 1)
            }
            return [row for row in final if row.call_key in keys]
        return super().query_calls(where_sql, include_deleted=include_deleted)

    def query_tsv(self, sql, *, params=None):
        marker = "/*erg-apart0 "
        if marker in sql:
            payload = _comment_payload(sql, marker)
            groups = hub_hybrid._apart0_groups(
                self._final_rows(),
                payload["sessions"],
                dict(payload["models"]),
                dict(payload["computers"]),
                hub_prices.load(),
            )
            return [[str(field) for field in row] for row in groups]
        return super().query_tsv(sql, params=params)


def _comment_payload(sql, marker):
    start = sql.index(marker) + len(marker)
    return json.loads(sql[start : sql.index("*/", start)])


def open_hybrid(test):
    scratch = tempfile.TemporaryDirectory()
    test.addCleanup(scratch.cleanup)
    disk = patch.object(hub_meta.shutil, "disk_usage")
    disk.start().return_value.free = hub_meta.MIN_FREE_BYTES
    test.addCleanup(disk.stop)
    path = Path(scratch.name) / "meta.db"
    store = hub_hybrid.HybridStore(path, ScorecardClickHouse())
    store.initialize()
    test.addCleanup(store.close)
    return store, path


def accept_hybrid(store, raw, machine="A", generation=1):
    remote = wire_machine(machine)
    return store.accept_batch(
        raw,
        delivery_protocol.digest(raw),
        enrollment=remote,
        machine=remote,
        generation=generation,
    )


class HybridScorecardTest(unittest.TestCase):
    def setUp_fixture(self, store=None, path=None):
        if store is None:
            store, path = open_hybrid(self)
        self.store, self.path = store, path
        fixture = json.loads(FIXTURE.read_text())
        public = hub_fields.public_models() | {"fixture-a", "fixture-b", "fixture-unpriced"}
        models = patch.object(hub_fields, "public_models", return_value=public)
        models.start()
        self.addCleanup(models.stop)
        ledger = self.path.with_name("prices.json")
        ledger.write_text(json.dumps(fixture["price_card"]))
        env = patch.dict(os.environ, ERG_PRICE_LEDGER=str(ledger))
        env.start()
        self.addCleanup(env.stop)
        events = defaultdict(list)
        for machine, tool, session, kind, parent in fixture["sessions"]:
            events[machine].append(
                dict(
                    t="session",
                    uid=f"{tool}:{session}",
                    ts=TS,
                    last_ts=TS,
                    tool=tool,
                    session=session,
                    kind=kind,
                    parent_session=parent,
                    usage_status="observed",
                )
            )
        fields = (
            "tool",
            "uid",
            "ts",
            "session",
            "model",
            "fresh_in",
            "cache_read",
            "cache_write",
            "out",
            "cache_write_5m",
            "cache_write_1h",
        )
        for machine, *values in fixture["calls"]:
            events[machine].append(dict(zip(fields, values), t="llm", kind="main", reasoning=0))
        batches = {machine: batch(rows, machine=machine) for machine, rows in events.items()}
        for machine, raw in batches.items():
            accept_hybrid(self.store, raw, machine=machine)
        fixture["work"] = [
            dict(record, job_id=hub_fields.opaque_id(record["job_id"]))
            for record in fixture["work"]
        ]
        return fixture, batches

    def assert_periods(self, fixture):
        for expected in fixture["expected"]:
            with self.subTest(start=expected["from"]):
                self.assertEqual(self.store.scorecard(expected["from"], expected["to"]), expected)

    def test_fixture_exact_results(self):
        fixture, _batches = self.setUp_fixture()
        self.store.accept_work(fixture["work"])
        self.assert_periods(fixture)

    def test_fixture_replay_is_idempotent(self):
        fixture, batches = self.setUp_fixture()
        self.store.accept_work(fixture["work"])
        self.store.accept_work(fixture["work"])
        for machine, raw in batches.items():
            accept_hybrid(self.store, raw, machine=machine)
        self.assert_periods(fixture)

    def test_fixture_reverse_order(self):
        fixture, _batches = self.setUp_fixture()
        self.store.accept_work(fixture["work"][::-1])
        self.assert_periods(fixture)

    def test_fixture_empty_period(self):
        fixture, _batches = self.setUp_fixture()
        self.store.accept_work(fixture["work"])
        self.assertEqual(
            self.store.scorecard(1796256000, 1796342400),
            {"from": 1796256000, "to": 1796342400, "ambiguous_calls": 0, "rows": []},
        )

    @unittest.skipUnless(os.environ.get("ERG_CLICKHOUSE_URL"), "live ClickHouse")
    def test_fixture_against_live_clickhouse(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        disk = patch.object(hub_meta.shutil, "disk_usage")
        disk.start().return_value.free = hub_meta.MIN_FREE_BYTES
        self.addCleanup(disk.stop)
        client = hub_clickhouse.ClickHouseClient(
            os.environ["ERG_CLICKHOUSE_URL"], database="erg_hub_scorecard_job5", table="calls"
        )
        self.addCleanup(client.close)
        store = hub_hybrid.HybridStore(Path(scratch.name) / "meta.db", client)
        store.initialize()
        self.addCleanup(store.close)
        fixture, _batches = self.setUp_fixture(store, Path(scratch.name) / "meta.db")
        store.accept_work(fixture["work"])
        self.assert_periods(fixture)
