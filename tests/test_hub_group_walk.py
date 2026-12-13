"""The closing walk must close exactly what the whole-ledger scan would.

``hub_store._groups`` stays in the source only as this oracle: every randomized
ledger below is built once through the normal ingest paths, then
``_closing_groups`` is compared against ``_groups`` filtered by the same readiness
rule ``close_expired`` applies. Links, parents, shared call keys, sessions that have
not arrived, open jobs, recent jobs and mixed call ages all appear, because any of
them can hold a group shut that the walk must leave shut.
"""

import random
import unittest
import uuid

from test_hub_store import TS, accept, batch, call, job, setup_hub

from erg import hub_fields, hub_store

DAY = 86400
RETENTION = hub_store.RETENTION_SECONDS
OLD = TS - 30 * DAY


def name(seed, index):
    return str(uuid.UUID(int=(seed << 40) | index))


def age(rng, cutoff):
    """Call ages straddle the cutoff, including both boundary seconds."""
    choice = rng.random()
    if choice < 0.55:
        return OLD - rng.randint(1, 20 * DAY)
    if choice < 0.7:
        return cutoff - 1
    if choice < 0.85:
        return cutoff
    return cutoff + rng.randint(1, DAY)


class GroupWalkEquivalence(unittest.TestCase):
    def compare(self, seed):
        rng = random.Random(seed)
        setup_hub(self)
        db = self.db
        cutoff = TS + RETENTION
        names = [name(seed, index) for index in range(rng.randint(3, 7))]
        ghosts = [name(seed, 90 + index) for index in range(rng.randint(0, 2))]
        events = []
        remote = []
        shared_pool = []
        for index, session in enumerate(names):
            parent = names[rng.randrange(index)] if index and rng.random() < 0.4 else None
            event = dict(
                t="session",
                uid=f"codex:{session}",
                ts=OLD,
                tool="codex",
                session=session,
            )
            if parent:
                event["parent_session"] = parent
            events.append(event)
            for number in range(rng.randint(0, 3)):
                uid = f"x:{seed}:{index}:{number}"
                events.append(
                    dict(call(uid=uid, out=rng.randint(1, 9)), session=session, ts=age(rng, cutoff))
                )
                shared_pool.append((uid, session))
        # Shared call keys join sessions. A key cannot repeat on one computer,
        # so every copy lands on machine B, and no key is copied there twice.
        copied = set()
        for _ in range(rng.randint(0, 3) if shared_pool else 0):
            uid, origin = rng.choice(shared_pool)
            target = rng.choice([item for item in names if item != origin])
            if uid in copied:
                continue
            copied.add(uid)
            remote.append(
                dict(call(uid=uid, out=rng.randint(1, 9)), session=target, ts=age(rng, cutoff))
            )
        jobs = []
        for number in range(rng.randint(1, 5)):
            picks = rng.sample(names + ghosts, k=rng.randint(1, 2))
            outcome = rng.choice(["finished", "failed", "cancelled", "open", "open"])
            finished = (
                None
                if outcome == "open"
                else rng.choice([cutoff - 1, cutoff, cutoff + rng.randint(1, DAY)])
            )
            jobs.append(
                job(
                    f"w{seed}_{number}",
                    sessions=[dict(tool="codex", session=item) for item in picks],
                    outcome=outcome,
                    finished_at=finished,
                )
            )
        accept(db, batch(events))
        if remote:
            accept(db, batch(remote, machine="B"), machine="B")
        hub_store.accept_work(db, jobs)

        all_groups = sorted(hub_store._groups(db))
        expected = sorted(
            group for group in all_groups if hub_store._ready(db, group[0], group[1], cutoff)
        )
        # close_expired confirms every candidate with the same readiness rule, so
        # the comparison applies it to the walk too; only ready groups must agree.
        walked = sorted(
            group
            for group in hub_store._closing_groups(db, cutoff)
            if hub_store._ready(db, group[0], group[1], cutoff)
        )
        self.assertEqual(walked, expected, f"seed {seed}: walk disagrees with the oracle")
        for group in hub_store._closing_groups(db, cutoff):
            self.assertIn(group, all_groups)

    def test_walk_matches_the_full_scan_on_randomized_ledgers(self):
        for seed in range(30):
            with self.subTest(seed=seed):
                self.compare(seed)

    def test_a_group_joined_only_through_a_new_call(self):
        setup_hub(self)
        db = self.db
        cutoff = TS + RETENTION
        first, second, third = name(7, 1), name(7, 2), name(7, 3)
        numbers = {}
        accept(
            db,
            batch(
                [
                    dict(call("x:key"), session=first, ts=OLD),
                    dict(call("y:key"), session=second, ts=OLD),
                    dict(call("z:key"), session=third, ts=OLD),
                ]
            ),
        )
        hub_store.accept_work(
            db,
            [
                job("jx", sessions=[dict(tool="codex", session=first)], finished_at=cutoff - 1),
                job("jy", sessions=[dict(tool="codex", session=second)], finished_at=cutoff - 1),
            ],
        )
        for session in (first, second, third):
            numbers[session] = db.execute(
                "SELECT id FROM sessions WHERE session=?", (session,)
            ).fetchone()[0]

        def oracle():
            return sorted(
                group
                for group in hub_store._groups(db)
                if hub_store._ready(db, group[0], group[1], cutoff)
            )

        def walked():
            return sorted(
                group
                for group in hub_store._closing_groups(db, cutoff)
                if hub_store._ready(db, group[0], group[1], cutoff)
            )

        before = walked()
        self.assertEqual(before, oracle())
        self.assertEqual(len(before), 3)

        # A brand new call reusing x's key from another computer joins the two.
        # Sharing always crosses computers: the key cannot repeat on one computer.
        accept(
            db,
            batch([dict(call("x:key", out=5), session=third, ts=OLD)], machine="B"),
            machine="B",
        )
        joined = walked()
        self.assertEqual(joined, oracle())
        self.assertEqual(len(joined), 2)
        pair = [group for group in joined if set(group[1]) == {numbers[first], numbers[third]}]
        self.assertEqual(len(pair), 1)
        self.assertEqual(pair[0][0], (hub_fields.opaque_id("jx"),))

        # The same trick with a call newer than the cutoff holds the merged group shut.
        accept(
            db,
            batch(
                [dict(call("y:key", out=6), session=first, ts=cutoff)],
                machine="B",
                first=2,
                revision=2,
            ),
            machine="B",
        )
        held = walked()
        self.assertEqual(held, oracle())
        self.assertEqual(held, [])


if __name__ == "__main__":
    unittest.main()
