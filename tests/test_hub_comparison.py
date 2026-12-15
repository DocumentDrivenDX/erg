"""Feed the same random records to the merged hub and the narrow layout.

Every reply, scorecard and saved review price must be identical, with no tolerance.
"""

import json
import os
import random
import tempfile
import unittest
from collections import Counter
from contextlib import closing, contextmanager
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

import hub_reference
from test_hub_scorecard import ScorecardClickHouse
from test_hub_store import TS, accept, batch, call, job, review, wire_machine

from erg import (
    delivery_protocol,
    hub_calls,
    hub_fields,
    hub_hybrid,
    hub_meta,
    hub_prices,
    hub_scorecard,
    hub_store,
)

SEQUENCES = int(os.environ.get("ERG_HUB_SEQUENCES", "60"))
FIRST = int(os.environ.get("ERG_HUB_FIRST_SEQUENCE", "0"))
STEPS = 40
COMPUTERS = ("A", "B", "C")
REVIEWER = hub_prices.REVIEWER
PRICED = ("gpt-5.5", "gpt-5.4")
MODELS = (*PRICED, *PRICED, "claude-opus-5-5", "claude-haiku-5-5", "invented", REVIEWER, REVIEWER)
SESSIONS = {
    "codex": [f"00000000-0000-4000-8000-{number:012d}" for number in range(1, 8)],
    "claude": [f"a{number:016d}" for number in range(1, 5)],
}
# Every one of these must really happen, or a passing comparison would prove too little.
CASES = """
repeat resync older conflict gap correction moved_session copy shared_call changed_parent
two_parents shared_session two_sessions null missing uncounted no_price no_cache_price
split_write huge review_call review_saved review_without_parent review_provisional ambiguous
tier_moved price_changed model_priced compaction closed
""".split()


def price_card(boundary, dearer, haiku):
    """Amounts are often half a millionth of a dollar, so one rounding too many would show."""
    entries = [
        dict(
            model="gpt-5.5",
            input=0.1 + dearer,
            cache_read=0.25,
            cache_write_5m=0.35,
            cache_write_1h=1.5,
            output=2.5,
            tiers=[
                dict(min_prompt_tokens=boundary, input=0.7, output=3.5),
                dict(min_prompt_tokens=3 * boundary, cache_write=0.15),
            ],
        ),
        dict(model="gpt-5.4", input=1.05, output=0.5),
        dict(model="claude-opus-5-5", input=5, cache_read=0.5, cache_write_5m=6.25, output=25),
    ]
    if haiku:
        entries.append(dict(model="claude-haiku-5-5", input=1, cache_read=0.1, output=5))
    return dict(
        reviewer_valuation="observed_parent_model_range.v1",
        entries=[dict(entry, as_of="2026-01-01", source="fixture") for entry in entries],
    )


class Sequence:
    """One random history, applied to both stores step by step."""

    def __init__(self, test, number, directory, hybrid=False):
        self.test = test
        self.hybrid = hybrid
        self.ch = None
        self.hub = None
        self.random = random.Random(number)
        self.seen = Counter()
        self.prices = Path(directory) / "prices.json"
        self.paths = Path(directory) / "old.db", Path(directory) / "new.db"
        self.card = [100, 0, False]
        self.generation = dict.fromkeys(COMPUTERS, 1)
        self.delivered = Counter()
        self.revision = Counter()
        self.sent = []
        self.calls = {}
        self.parents = {}
        self.jobs = {}
        self.old = self.new = None
        self.start_servers()

    def start_servers(self):
        self.close()
        self.prices.write_text(json.dumps(price_card(*self.card)))
        self.old = hub_reference.connect(self.paths[0])
        if not self.hybrid:
            hub_store.initialize(self.paths[1])
            self.new = hub_store.connect(self.paths[1])
            return
        if self.ch is None:
            self.ch = ScorecardClickHouse()
        self.hub = hub_hybrid.HybridStore(self.paths[1], self.ch)
        self.hub.initialize()
        self.new = self.hub

    def _accept_batch(self, raw, computer, generation):
        if not self.hybrid:
            return accept(self.new, raw, machine=computer, generation=generation)
        remote = wire_machine(computer)
        return self.hub.accept_batch(
            raw,
            delivery_protocol.digest(raw),
            enrollment=remote,
            machine=remote,
            generation=generation,
        )

    def _accept_work(self, records):
        if not self.hybrid:
            return hub_store.accept_work(self.new, records)
        return self.hub.accept_work(records)

    def read_scorecard(self, start, end):
        if self.hybrid:
            return self.hub.scorecard(start, end)
        return hub_scorecard.scorecard(self.new, start, end)

    def close(self):
        for db in (self.old, self.new):
            if db is not None:
                db.close()

    def both(self, old, new):
        replies = []
        for action in (old, new):
            try:
                replies.append(action())
            except hub_fields.HubError as error:
                replies.append((error.status, error.code))
        self.test.assertEqual(*replies)
        return replies[0]

    def tokens(self):
        return self.random.choice((0, 0, 1, 2, 3, 5, 25, 50, 75, 100, 101, 150, 301))

    def call(self, computer):
        pick = self.random
        tool = pick.choice(("codex", "codex", "codex", "claude"))
        uid = ("x:" if tool == "codex" else "c:") + f"call-{pick.randrange(9)}"
        event = dict(
            t="llm",
            tool=tool,
            uid=uid,
            session=pick.choice(SESSIONS[tool]),
            ts=TS + pick.randrange(60),
            model=pick.choice(MODELS),
            kind=pick.choice(hub_calls.KINDS),
            reasoning=self.tokens(),
            **{field: self.tokens() for field in hub_fields.MAIN_TOKENS},
        )
        known = self.calls.get(uid, {})
        mine = known.get(computer)
        others = [copy for name, copy in known.items() if name != computer]
        if mine and pick.random() < 0.7:
            event["session"] = mine["session"]
        elif others and pick.random() < 0.7:
            event["session"] = others[0]["session"]
        if pick.random() < 0.4:
            five = pick.randint(0, event["cache_write"])
            hour = event["cache_write"] - five + (pick.random() < 0.2)
            event.update(cache_write_5m=five, cache_write_1h=hour)
            self.seen["split_write"] += five + hour == event["cache_write"] > 0
        if pick.random() < 0.3:
            event["usage_kind"] = pick.choice(hub_calls.USAGE_KINDS)
            self.seen["uncounted"] += event["usage_kind"] != "observed"
        unusual = pick.random()
        field = pick.choice(hub_fields.MAIN_TOKENS)
        if unusual < 0.05:
            event[field] = None
            self.seen["null"] += 1
        elif unusual < 0.1:
            del event[field]
            self.seen["missing"] += 1
        elif unusual < 0.16:
            event[field] = pick.choice((2**32, 2**32 + 1, 2**62 + 1, 2**63 - 1))
            self.seen["huge"] += 1
        self.seen["correction"] += mine is not None
        self.seen["moved_session"] += bool(mine and mine["session"] != event["session"])
        self.seen["copy"] += bool(others)
        self.seen["shared_call"] += any(copy["session"] != event["session"] for copy in others)
        self.seen["review_call"] += event["model"] == REVIEWER
        self.seen["no_price"] += event["model"] in ("invented", "claude-haiku-5-5")
        self.seen["no_cache_price"] += event["model"] == "gpt-5.4" and bool(event.get("cache_read"))
        self.seen["compaction"] += event["kind"] == "compaction"
        self.calls.setdefault(uid, {})[computer] = event
        return event

    def session(self, computer):
        pick = self.random
        tool = pick.choice(("codex", "codex", "codex", "claude"))
        session = pick.choice(SESSIONS[tool])
        known = self.parents.setdefault((tool, session), {})
        parent = pick.choice((*SESSIONS[tool], "", None))
        if known and pick.random() < 0.6:
            parent = pick.choice(sorted(known.values(), key=str))
        event = dict(
            t="session",
            uid=f"{tool}:{session}",
            tool=tool,
            session=session,
            ts=TS + pick.randrange(60),
            kind="main",
        )
        if parent is not None:
            event["parent_session"] = parent
        self.seen["changed_parent"] += known.get(computer, parent) != parent
        known[computer] = parent
        self.seen["two_parents"] += len({name for name in known.values() if name}) > 1
        return event

    def send(self, raw, computer, generation):
        return self.both(
            lambda: hub_reference.accept_batch(
                self.old,
                raw,
                delivery_protocol.digest(raw),
                enrollment=wire_machine(computer),
                machine=wire_machine(computer),
                generation=generation,
            ),
            lambda: self._accept_batch(raw, computer, generation),
        )

    def usage(self):
        pick = self.random
        computer = pick.choice(COMPUTERS)
        if self.sent and pick.random() < 0.1:
            raw, sender, generation = pick.choice(self.sent)
            self.seen["repeat"] += isinstance(self.send(raw, sender, generation), dict)
            return
        if pick.random() < 0.08:
            self.generation[computer] += 1
            self.delivered[computer] = 0
            self.seen["resync"] += 1
        calls = json.dumps(self.calls), json.dumps(list(self.parents.items()))
        events = [
            self.call(computer) if pick.random() < 0.75 else self.session(computer)
            for _ in range(pick.randint(1, 6))
        ]
        revision = self.revision[computer] + 1
        if pick.random() < 0.15:
            revision = pick.randint(1, revision)
            self.seen["older"] += 1
        first = self.delivered[computer] + 1
        if pick.random() < 0.04:
            first += 1
        generation = self.generation[computer]
        raw = batch(events, machine=computer, generation=generation, first=first, revision=revision)
        reply = self.send(raw, computer, generation)
        if isinstance(reply, dict):
            self.delivered[computer] += len(events)
            self.revision[computer] = max(self.revision[computer], revision + len(events) - 1)
            self.sent.append((raw, computer, generation))
            return
        self.seen[{"conflict": "conflict", "resync_required": "gap"}[reply[1]]] += 1
        self.calls = json.loads(calls[0])
        self.parents = {tuple(key): value for key, value in json.loads(calls[1])}

    def work(self):
        pick = self.random
        number = pick.randrange(6)
        job = self.jobs.get(number) or dict(
            type="job",
            job_id=hub_fields.opaque_id(f"job-{number}"),
            revision=0,
            agent=pick.choice(("codex", "claude")),
            model=pick.choice(("gpt-5.5", "invented")),
            started_at=TS + pick.randrange(50),
        )
        outcome = pick.choice(("open", "finished", "failed", "cancelled"))
        tool = pick.choice(("codex", "codex", "claude"))
        job = dict(
            job,
            revision=job["revision"] + 1,
            outcome=outcome,
            finished_at=None if outcome == "open" else job["started_at"] + pick.randrange(40),
            sessions=[
                dict(tool=tool, session=session)
                for session in pick.sample(SESSIONS[tool], pick.randint(0, 3))
            ],
        )
        records = [job]
        if pick.random() < 0.5:
            records.append(
                review(
                    pick.randint(1, 4),
                    job_id=f"job-{number}",
                    round=pick.randint(1, 3),
                    verdict=pick.choice(("pass", "changes")),
                )
            )
        reply = self.both(
            lambda: hub_reference.accept_work(self.old, records),
            lambda: self._accept_work(records),
        )
        if isinstance(reply, dict):
            self.jobs[number] = job
            links = [
                (link["tool"], link["session"])
                for other in self.jobs.values()
                for link in other["sessions"]
            ]
            self.seen["shared_session"] += len(set(links)) < len(links)
            self.seen["two_sessions"] += len(job["sessions"]) >= 2

    def change_prices(self):
        boundary, dearer, haiku = self.card
        choice = self.random.random()
        if choice < 0.5:
            boundary = self.random.choice([value for value in (25, 50, 100) if value != boundary])
            self.seen["tier_moved"] += 1
        elif choice < 0.7:
            dearer = round(dearer + 0.05, 2)
            self.seen["price_changed"] += 1
        else:
            haiku = not haiku
            self.seen["model_priced"] += haiku
        self.card = [boundary, dearer, haiku]
        with patch("sys.stderr"):
            self.start_servers()

    def step(self):
        choice = self.random.random()
        if choice < 0.68:
            self.usage()
        elif choice < 0.95:
            self.work()
        else:
            self.change_prices()
        self.check()

    def check(self):
        for start, end in ((TS, TS + 60), (TS, TS + 25), (TS + 25, TS + 60)):
            old = hub_reference.scorecard(self.old, start, end)
            new = self.read_scorecard(start, end)
            # Compare the encoded form too: 1 and 1.0 are equal in Python and differ on the wire.
            self.test.assertEqual(old, new)
            self.test.assertEqual(json.dumps(old), json.dumps(new))
        self.seen["ambiguous"] += new["ambiguous_calls"] > 0
        self.check_totals()
        self.check_reviews()

    def check_totals(self):
        if self.hybrid:
            return
        stored = {
            tuple(row[:3]): tuple(row[3:])
            for row in self.new.execute("SELECT * FROM session_totals")
        }
        names = hub_calls.Names(self.new, hub_prices.load())
        self.test.assertEqual(stored, hub_calls.totals(self.new, names))

    def check_reviews(self):
        old = {
            (machine, uid): json.loads(price)
            for machine, uid, price in self.old.execute("SELECT * FROM hub_review_prices")
        }
        if self.hybrid:
            self._check_hybrid_reviews(old)
            return
        stored = self.new.execute(
            "SELECT m.machine,c.key,p.low,p.high,p.models FROM review_prices p "
            "JOIN calls c ON c.id=p.call JOIN computers m ON m.id=c.computer"
        )
        new = {
            (machine, key): dict(low=low, high=high, models=json.loads(models))
            for machine, key, low, high, models in stored
        }
        tools = {"x": "codex", "c": "claude"}
        expected = {
            (machine, hub_calls.call_key(tools[uid[0]], uid)): price
            for (machine, uid), price in old.items()
        }
        self.test.assertEqual(expected, new)
        seen = "SELECT model FROM hub_review_models ORDER BY model"
        names = "SELECT name FROM review_models JOIN models ON id=model ORDER BY name"
        self.test.assertEqual(self.old.execute(seen).fetchall(), self.new.execute(names).fetchall())
        self.seen["review_saved"] += len(new)
        waiting = self.new.execute(
            "SELECT count(*),sum(s.parent IS NULL) FROM calls c LEFT JOIN session_copies s "
            "ON s.session=c.session AND s.computer=c.computer WHERE c.model="
            "(SELECT id FROM models WHERE name=?) AND c.id NOT IN (SELECT call FROM review_prices)",
            (REVIEWER,),
        ).fetchone()
        self.seen["review_provisional"] += waiting[0]
        self.seen["review_without_parent"] += waiting[1] or 0

    def _check_hybrid_reviews(self, old):
        tools = {"x": "codex", "c": "claude"}
        expected = {
            (machine, hub_calls.call_key(tools[uid[0]], uid)): price
            for (machine, uid), price in old.items()
        }
        with self.hub.meta.readonly() as db:
            stored = db.execute(
                "SELECT m.machine,p.call_key,p.low,p.high,p.models FROM review_prices p "
                "JOIN computers m ON m.id=p.computer"
            )
            new = {
                (machine, key): dict(low=low, high=high, models=json.loads(models))
                for machine, key, low, high, models in stored
            }
            self.test.assertEqual(expected, new)
            seen = self.old.execute("SELECT model FROM hub_review_models ORDER BY model").fetchall()
            names = db.execute(
                "SELECT name FROM review_models JOIN models ON id=model ORDER BY name"
            ).fetchall()
            self.test.assertEqual(seen, names)
            reviewer = db.execute("SELECT id FROM models WHERE name=?", (REVIEWER,)).fetchone()
            saved = set(db.execute("SELECT call_key,computer FROM review_prices"))
            parents = {
                (session, computer): parent
                for session, computer, parent in db.execute(
                    "SELECT session,computer,parent FROM session_copies"
                )
            }
        waiting = []
        if reviewer is not None:
            for row in self.ch.query_calls(f"model = {reviewer[0]}"):
                if row.model == reviewer[0] and (row.call_key, row.computer) not in saved:
                    waiting.append(row)
        self.seen["review_saved"] += len(new)
        self.seen["review_provisional"] += len(waiting)
        self.seen["review_without_parent"] += sum(
            parents.get((row.session, row.computer)) is None for row in waiting
        )

    def plant_overflow(self):
        """Put one job's token sum past a signed 64-bit integer, on both stores."""
        session = "00000000-0000-4000-8000-00000000ff01"
        big = 2**62 + 1
        computer = "A"
        events = [
            dict(call("x:huge-a", big), session=session, ts=TS),
            dict(call("x:huge-b", big), session=session, ts=TS + 1),
        ]
        generation = self.generation[computer]
        first = self.delivered[computer] + 1
        revision = self.revision[computer] + 1
        raw = batch(events, machine=computer, generation=generation, first=first, revision=revision)
        reply = self.send(raw, computer, generation)
        self.test.assertIsInstance(reply, dict)
        self.delivered[computer] += len(events)
        self.revision[computer] = max(self.revision[computer], revision + len(events) - 1)
        owned = job(
            "huge-job",
            sessions=[dict(tool="codex", session=session)],
            started_at=TS,
            finished_at=TS + 10,
        )
        reply = self.both(
            lambda: hub_reference.accept_work(self.old, [owned]),
            lambda: self._accept_work([owned]),
        )
        self.test.assertIsInstance(reply, dict)
        self.seen["huge"] += 1

    def settle(self):
        """Close far in the future, then show that closed calls cannot change the totals."""
        if self.hybrid:
            return
        windows = ((TS, TS + 60), (TS, TS + 25), (TS + 25, TS + 60))
        before = [hub_scorecard.scorecard(self.new, *window) for window in windows]
        now = TS + 1000 + hub_store.RETENTION_SECONDS
        closed = hub_store.close_expired(self.new, now)
        self.seen["closed"] += closed > 0
        for window, snapshot in zip(windows, before):
            old = hub_reference.scorecard(self.old, *window)
            new = hub_scorecard.scorecard(self.new, *window)
            self.test.assertEqual(new, old)
            self.test.assertEqual(json.dumps(new), json.dumps(old))
            self.test.assertEqual(new, snapshot)
        if not closed:
            return
        kept = self.new.execute("SELECT count(*) FROM calls").fetchone()[0]
        if self.sent:
            raw, computer, generation = self.sent[-1]
            accept(self.new, raw, machine=computer, generation=generation)
        self.disturb_closed()
        self.test.assertEqual(self.new.execute("SELECT count(*) FROM calls").fetchone()[0], kept)
        for window, snapshot in zip(windows, before):
            self.test.assertEqual(hub_scorecard.scorecard(self.new, *window), snapshot)
        self.link_settled_session(before, windows)

    def disturb_closed(self):
        closed = {row[0] for row in self.new.execute("SELECT key FROM closed_calls")}
        for copies in self.calls.values():
            for computer, event in copies.items():
                prefix = "x" if event["tool"] == "codex" else "c"
                head, _, tail = event["uid"].partition(":")
                body = tail if head == prefix else event["uid"]
                uid = prefix + ":" + hub_fields.opaque_id(body)
                if hub_calls.call_key(event["tool"], uid) not in closed:
                    continue
                moved = next(
                    session for session in SESSIONS[event["tool"]] if session != event["session"]
                )
                self.send_new(computer, [dict(event, ts=event["ts"] + 1, session=moved)])
                self.send_new(computer, [dict(event, out=changed_out(event))], revision=1)
                self.closed_event = event
                return

    def send_new(self, computer, events, revision=None):
        generation = self.generation[computer]
        first = self.delivered[computer] + 1
        if revision is None:
            revision = self.revision[computer] + 1
        raw = batch(events, machine=computer, generation=generation, first=first, revision=revision)
        accept(self.new, raw, machine=computer, generation=generation)
        self.delivered[computer] += len(events)
        self.revision[computer] = max(self.revision[computer], revision + len(events) - 1)

    def link_settled_session(self, before, windows):
        event = getattr(self, "closed_event", None)
        if event is None or event["tool"] not in SESSIONS:
            return
        hub_store.accept_work(
            self.new,
            [
                job(
                    "later",
                    agent=event["tool"],
                    model="gpt-5.5-pro",
                    sessions=[dict(tool=event["tool"], session=event["session"])],
                )
            ],
        )
        for window, snapshot in zip(windows, before):
            after = hub_scorecard.scorecard(self.new, *window)
            self.test.assertEqual(after["ambiguous_calls"], snapshot["ambiguous_calls"])
            later = {(row["agent"], row["model"]): row for row in after["rows"]}
            for row in snapshot["rows"]:
                self.test.assertEqual(later[row["agent"], row["model"]], row)
            extra = [
                row
                for row in after["rows"]
                if (row["agent"], row["model"])
                not in {(item["agent"], item["model"]) for item in snapshot["rows"]}
            ]
            for row in extra:
                self.test.assertEqual(row["calls"], 0)


def changed_out(event):
    """A different legal token count. The wire stops at 2^63-1."""
    out = event.get("out") or 0
    return out - 1 if out == 2**63 - 1 else out + 1


class HubComparisonTest(unittest.TestCase):
    maxDiff = None

    def test_disturbing_a_closed_call_stays_under_the_wire_limit(self):
        limit = 2**63 - 1
        self.assertEqual(changed_out(dict(out=limit)), limit - 1)
        self.assertTrue(hub_fields.whole(changed_out(dict(out=limit)), 0))
        self.assertEqual(changed_out(dict(out=0)), 1)
        self.assertEqual(changed_out({}), 1)

    def test_random_histories_give_identical_results(self):
        seen = Counter()
        for number in range(FIRST, FIRST + SEQUENCES):
            with self.subTest(sequence=number), tempfile.TemporaryDirectory() as directory:
                seen += self.compare(number, directory)
        self.assertEqual([case for case in CASES if not seen[case]], [])

    def test_random_histories_match_the_hybrid_store(self):
        seen = Counter()
        for number in range(FIRST, FIRST + SEQUENCES):
            with self.subTest(sequence=number), tempfile.TemporaryDirectory() as directory:
                seen += self.compare(number, directory, hybrid=True)
        self.assertEqual([case for case in CASES if case != "closed" and not seen[case]], [])

    def test_two_sessions_and_a_hand_price_survive_shared_helpers(self):
        """One job's two sessions count each winning call once, at a hand price.

        Session totals omit a call that sits in both sessions, and both stores ask
        hub_prices for the cost, so the usual checks would miss either fault.
        """
        first, second = SESSIONS["codex"][:2]
        card = dict(
            reviewer_valuation="observed_parent_model_range.v1",
            entries=[
                dict(
                    model="gpt-5.5",
                    as_of="2026-01-01",
                    source="fixture",
                    input=0.1,
                    cache_read=0.25,
                    cache_write_5m=0.35,
                    cache_write_1h=1.5,
                    output=2.5,
                    tiers=[],
                )
            ],
        )

        def priced(uid, session, out, fresh=0, **extra):
            return dict(
                call(uid, out),
                session=session,
                model="gpt-5.5",
                fresh_in=fresh,
                cache_read=0,
                cache_write=0,
                **extra,
            )

        left = [
            priced("x:only-a", first, 10, 5),
            priced("x:shared", first, 4),
            priced("x:kept", first, 3),
        ]
        right = [
            priced("x:only-b", second, 7, 5),
            priced("x:shared", second, 4),
            priced("x:kept", second, 1000, usage_kind="summary_only"),
        ]
        owned = job(
            sessions=[
                dict(tool="codex", session=first),
                dict(tool="codex", session=second),
            ],
            model="gpt-5.5",
        )
        with tempfile.TemporaryDirectory() as directory, self.settings(directory):
            Path(directory, "prices.json").write_text(json.dumps(card))
            old = hub_reference.connect(Path(directory) / "old.db")
            hub_store.initialize(Path(directory) / "new.db")
            new = hub_store.connect(Path(directory) / "new.db")
            self.addCleanup(old.close)
            self.addCleanup(new.close)
            for machine, events in (("A", left), ("B", right)):
                raw = batch(events, machine=machine)
                digest = delivery_protocol.digest(raw)
                hub_reference.accept_batch(
                    old,
                    raw,
                    digest,
                    enrollment=wire_machine(machine),
                    machine=wire_machine(machine),
                    generation=1,
                )
                accept(new, raw, machine=machine)
            hub_reference.accept_work(old, [owned])
            hub_store.accept_work(new, [owned])
            old_card = hub_reference.scorecard(old, TS, TS + 60)
            new_card = hub_scorecard.scorecard(new, TS, TS + 60)
            self.assertEqual(old_card, new_card)
            (row,) = new_card["rows"]
            # 5*0.1 + 10*2.5, 5*0.1 + 7*2.5, 4*2.5 and 3*2.5 millionths, summed then rounded.
            hand = float(Decimal(61).scaleb(-6))
            self.assertEqual(
                (
                    row["calls"],
                    row["fresh_in"],
                    row["out"],
                    row["unpriced_calls"],
                    row["known_cost_low_usd"],
                    row["known_cost_high_usd"],
                    row["cost_low_usd"],
                ),
                (4, 10, 24, 0, hand, hand, hand),
            )
            stored_out = new.execute("SELECT coalesce(sum(out), 0) FROM session_totals").fetchone()
            self.assertEqual(stored_out[0], 20)

    def test_review_is_priced_when_its_parents_unpriced_call_moves_away(self):
        parent, child, elsewhere = SESSIONS["codex"][:3]
        base = dict(call(), fresh_in=100)
        with tempfile.TemporaryDirectory() as directory, self.settings(directory):
            with closing(Sequence(self, 0, directory)) as sequence:
                first = [
                    dict(
                        t="session",
                        uid=f"codex:{child}",
                        tool="codex",
                        session=child,
                        ts=TS,
                        parent_session=parent,
                    ),
                    dict(base, uid="x:review", session=child, model=REVIEWER),
                    dict(base, uid="x:priced", session=parent, model="gpt-5.5"),
                    dict(base, uid="x:unpriced", session=parent, model="invented"),
                ]
                sequence.send(batch(first), "A", 1)
                sequence.check()
                self.assertEqual(sequence.seen["review_saved"], 0)
                moved = dict(first[-1], session=elsewhere)
                sequence.send(batch([moved], first=5, revision=5), "A", 1)
                sequence.check()
                self.assertEqual(sequence.seen["review_saved"], 1)

    def compare(self, number, directory, hybrid=False):
        with self.settings(directory), closing(
            Sequence(self, number, directory, hybrid)
        ) as sequence:
            for _ in range(STEPS):
                sequence.step()
            if number == 0:
                sequence.plant_overflow()
            sequence.settle()
            return sequence.seen

    @contextmanager
    def settings(self, directory):
        prices = str(Path(directory) / "prices.json")
        with patch.dict(os.environ, ERG_PRICE_LEDGER=prices), patch.object(
            hub_store.shutil, "disk_usage"
        ) as disk, patch.object(hub_meta.shutil, "disk_usage") as meta_disk:
            disk.return_value.free = hub_store.MIN_FREE_BYTES
            meta_disk.return_value.free = hub_meta.MIN_FREE_BYTES
            yield
