"""One narrow row per copy of a call, with totals per session that follow every change."""

import hashlib
import json
from collections import defaultdict

from . import hub_fields, hub_prices
from .hub_fields import HubError

SCHEMA = """
CREATE TABLE IF NOT EXISTS models(
 id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE, tiers TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS sessions(
 id INTEGER PRIMARY KEY, tool TEXT NOT NULL, session TEXT NOT NULL, parent INTEGER,
 UNIQUE(tool,session)
);
CREATE INDEX IF NOT EXISTS sessions_by_parent ON sessions(parent) WHERE parent IS NOT NULL;
CREATE TABLE IF NOT EXISTS session_copies(
 session INTEGER NOT NULL, computer INTEGER NOT NULL, generation INTEGER NOT NULL,
 revision INTEGER NOT NULL, content_hash BLOB NOT NULL, parent INTEGER,
 PRIMARY KEY(session,computer)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS session_copies_by_parent ON session_copies(parent,computer)
 WHERE parent IS NOT NULL;
CREATE TABLE IF NOT EXISTS calls(
 id INTEGER PRIMARY KEY, key BLOB NOT NULL, computer INTEGER NOT NULL,
 generation INTEGER NOT NULL, revision INTEGER NOT NULL, content_hash BLOB NOT NULL,
 session INTEGER NOT NULL, ts INTEGER NOT NULL, model INTEGER NOT NULL,
 kind INTEGER, usage_kind INTEGER, fresh_in INTEGER, cache_read INTEGER,
 cache_write INTEGER, out INTEGER, reasoning INTEGER, cache_write_5m INTEGER,
 cache_write_1h INTEGER, apart INTEGER NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS calls_by_key ON calls(key,computer);
CREATE INDEX IF NOT EXISTS calls_by_session ON calls(session,computer,model);
CREATE INDEX IF NOT EXISTS calls_apart ON calls(session) WHERE apart=1;
CREATE TABLE IF NOT EXISTS session_totals(
 session INTEGER NOT NULL, model INTEGER NOT NULL, price_group INTEGER NOT NULL,
 calls INTEGER NOT NULL, fresh_in INTEGER NOT NULL, cache_read INTEGER NOT NULL,
 cache_write INTEGER NOT NULL, out INTEGER NOT NULL, cache_write_5m INTEGER NOT NULL,
 cache_write_1h INTEGER NOT NULL, PRIMARY KEY(session,model,price_group)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS review_prices(
 call INTEGER PRIMARY KEY, low TEXT NOT NULL, high TEXT NOT NULL, models TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS review_models(model INTEGER PRIMARY KEY);
CREATE TABLE IF NOT EXISTS closed_calls(key BLOB PRIMARY KEY) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS closed_jobs(
 job_id TEXT PRIMARY KEY,
 calls INTEGER NOT NULL,
 fresh_in TEXT NOT NULL,
 cache_read TEXT NOT NULL,
 cache_write TEXT NOT NULL,
 out TEXT NOT NULL,
 unknown_token_calls INTEGER NOT NULL,
 other_model_calls INTEGER NOT NULL,
 priced INTEGER NOT NULL,
 unpriced INTEGER NOT NULL,
 low TEXT,
 high TEXT
);
CREATE TABLE IF NOT EXISTS closed_ambiguous(
 jobs TEXT PRIMARY KEY,
 calls INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS late_calls(
 id INTEGER PRIMARY KEY CHECK (id=1),
 calls INTEGER NOT NULL,
 fresh_in TEXT NOT NULL,
 cache_read TEXT NOT NULL,
 cache_write TEXT NOT NULL,
 out TEXT NOT NULL
);
"""
KINDS = ("main", "subagent", "review", "compaction")
USAGE_KINDS = ("observed", "unknown", "summary_only")
MAIN = hub_fields.MAIN_TOKENS
SUMS = (*MAIN, "cache_write_5m", "cache_write_1h")
CONTENT = (
    "session ts model kind usage_kind fresh_in cache_read cache_write out reasoning "
    "cache_write_5m cache_write_1h"
).split()
COLUMNS = ("id", "key", "computer", *CONTENT)
UNKNOWN = -1
# SQLite turns a sum beyond 64 bits into a rounded number, so calls this large are never summed.
LARGEST_SUMMED = 2**32


def call_key(tool, uid):
    return hashlib.sha256(f"{tool}\0{uid}".encode()).digest()


class Names:
    """Model names and computers as stored, checked against the price card in use."""

    def __init__(self, db, card):
        self.db = db
        self.card = card
        self.models = {}
        self.model_ids = {}
        for number, name, tiers in db.execute("SELECT id,name,tiers FROM models"):
            if json.loads(tiers) != hub_prices.thresholds(name, card):
                # The totals were grouped for other tiers. Only a server start regroups them.
                raise HubError(503, "unavailable")
            self.models[number] = name
            self.model_ids[name] = number
        self.computers = dict(db.execute("SELECT id,machine FROM computers"))

    def model_id(self, name):
        if name not in self.model_ids:
            tiers = json.dumps(hub_prices.thresholds(name, self.card))
            number = self.db.execute(
                "INSERT INTO models(name,tiers) VALUES(?,?)", (name, tiers)
            ).lastrowid
            self.models[number] = name
            self.model_ids[name] = number
        return self.model_ids[name]

    def copies(self, key):
        """Read every copy of a call, with its model name."""
        fields = ",".join(COLUMNS)
        return [
            self.named(dict(zip(COLUMNS, row)))
            for row in self.db.execute(f"SELECT {fields} FROM calls WHERE key=?", (key,))
        ]

    def named(self, copy):
        return dict(copy, model=self.models[copy["model"]])

    def ranked(self, copies):
        """Order the copies that count, best first: most output, latest, then computer."""
        counted = [
            copy
            for copy in copies
            if copy["usage_kind"] in (None, USAGE_KINDS.index("observed"))
            or hub_prices.unknown(copy)
        ]
        return sorted(
            counted,
            key=lambda copy: (
                copy["out"] is None,
                -(copy["out"] or 0),
                -copy["ts"],
                self.computers[copy["computer"]],
            ),
        )

    def share(self, copies):
        """Return whether a call stays out of the totals, or else the total it adds to.

        A call in several sessions, a review call and an enormous call are worked out one by
        one when a scorecard needs them.
        """
        ranked = self.ranked(copies)
        if (
            len({copy["session"] for copy in ranked}) > 1
            or any(copy["model"] == hub_prices.REVIEWER for copy in copies)
            or any((copy[field] or 0) > LARGEST_SUMMED for copy in copies for field in SUMS)
        ):
            return True, None
        if not ranked:
            return False, None
        best = ranked[0]
        group, sums = self.group(best)
        return False, ((best["session"], self.model_id(best["model"]), group), (1, *sums))

    def group(self, call):
        """Within a group the price is linear, so a sum is priced like its calls."""
        if hub_prices.unknown(call):
            return UNKNOWN, (0,) * len(SUMS)
        tokens = hub_prices.split(call)
        kinds = (tokens["cache_read"] > 0) * 2 + (tokens["cache_write"] > 0)
        return hub_prices.tier(call, self.card) * 4 + kinds, tuple(tokens[field] for field in SUMS)


def group_price(model, group, sums, card):
    if group == UNKNOWN:
        return None
    return hub_prices.amounts(model, group // 4, dict(zip(SUMS, sums)), card)


def closed_call(db, event):
    """A deleted call is acknowledged from any computer, date, session or version."""
    if event["t"] != "llm":
        return False
    return (
        db.execute(
            "SELECT 1 FROM closed_calls WHERE key=?",
            (call_key(event["tool"], event["uid"]),),
        ).fetchone()
        is not None
    )


def previous_version(db, computer, event):
    """Return the stored generation, revision and content hash of this computer's copy."""
    if event["t"] == "llm":
        return db.execute(
            "SELECT generation,revision,content_hash FROM calls WHERE key=? AND computer=?",
            (call_key(event["tool"], event["uid"]), computer),
        ).fetchone()
    return db.execute(
        "SELECT c.generation,c.revision,c.content_hash FROM sessions s "
        "JOIN session_copies c ON c.session=s.id WHERE s.tool=? AND s.session=? AND c.computer=?",
        (event["tool"], event["session"], computer),
    ).fetchone()


class Writer:
    """Apply one computer's checked batch inside the caller's transaction."""

    def __init__(self, db, computer, card):
        self.db = db
        self.computer = computer
        self.names = Names(db, card)
        self.sessions = {}
        self.touched = set()
        self.deltas = defaultdict(lambda: [0] * (1 + len(SUMS)))

    def apply(self, pending):
        for version, event, before in pending:
            write = self._call if event["t"] == "llm" else self._session
            write(version, event, before is not None and before[2] == version[2])
        self._write_totals()
        self._refresh_reviews()

    def _session_id(self, tool, session):
        identity = (tool, session)
        if identity not in self.sessions:
            row = self.db.execute(
                "SELECT id FROM sessions WHERE tool=? AND session=?", identity
            ).fetchone()
            self.sessions[identity] = (
                row[0]
                if row
                else self.db.execute(
                    "INSERT INTO sessions(tool,session) VALUES(?,?)", identity
                ).lastrowid
            )
        return self.sessions[identity]

    def _session(self, version, event, same):
        session = self._session_id(event["tool"], event["session"])
        if same:
            self.db.execute(
                "UPDATE session_copies SET generation=?,revision=? WHERE session=? AND computer=?",
                (*version[:2], session, self.computer),
            )
            return
        name = event.get("parent_session")
        parent = self._session_id(event["tool"], name) if name else None
        self.db.execute(
            "INSERT OR REPLACE INTO session_copies VALUES(?,?,?,?,?,?)",
            (session, self.computer, *version, parent),
        )
        # Computers that name different parents leave the session without one.
        parents = self.db.execute(
            "SELECT DISTINCT parent FROM session_copies WHERE session=? AND parent IS NOT NULL "
            "LIMIT 2",
            (session,),
        ).fetchall()
        self.db.execute(
            "UPDATE sessions SET parent=? WHERE id=?",
            (parents[0][0] if len(parents) == 1 else None, session),
        )
        self.touched.add(session)

    def _call(self, version, event, same):
        key = call_key(event["tool"], event["uid"])
        if same:
            self.db.execute(
                "UPDATE calls SET generation=?,revision=? WHERE key=? AND computer=?",
                (*version[:2], key, self.computer),
            )
            return
        before = self.names.copies(key)
        mine = [copy for copy in before if copy["computer"] == self.computer]
        copy = {field: event.get(field) for field in CONTENT}
        copy.update(
            key=key,
            computer=self.computer,
            session=self._session_id(event["tool"], event["session"]),
            kind=KINDS.index(event["kind"]) if "kind" in event else None,
            usage_kind=USAGE_KINDS.index(event["usage_kind"]) if "usage_kind" in event else None,
        )
        apart, total = self.names.share([c for c in before if c not in mine] + [copy])
        was_apart, old_total = self.names.share(before) if before else (apart, None)
        self._add(old_total, -1)
        self._add(total, 1)
        values = [copy[field] for field in CONTENT]
        values[CONTENT.index("model")] = self.names.model_id(copy["model"])
        if mine:
            fields = ",".join(f"{field}=?" for field in CONTENT)
            self.db.execute(
                f"UPDATE calls SET generation=?,revision=?,content_hash=?,{fields},apart=? "
                "WHERE id=?",
                (*version, *values, apart, mine[0]["id"]),
            )
            self.db.execute("DELETE FROM review_prices WHERE call=?", (mine[0]["id"],))
            self.touched.add(mine[0]["session"])
        else:
            fields = ",".join(CONTENT)
            marks = ",".join("?" * (6 + len(CONTENT)))
            self.db.execute(
                f"INSERT INTO calls(key,computer,generation,revision,content_hash,{fields},apart) "
                f"VALUES({marks})",
                (key, self.computer, *version, *values, apart),
            )
        if was_apart != apart:
            self.db.execute("UPDATE calls SET apart=? WHERE key=?", (apart, key))
        self.touched.add(copy["session"])

    def _add(self, total, sign):
        if total is not None:
            sums = self.deltas[total[0]]
            for index, amount in enumerate(total[1]):
                sums[index] += sign * amount

    def _write_totals(self):
        fields = ("calls", *SUMS)
        added = ",".join(f"{field}={field}+excluded.{field}" for field in fields)
        marks = ",".join("?" * (3 + len(fields)))
        changed = [(*key, *sums) for key, sums in sorted(self.deltas.items()) if any(sums)]
        self.db.executemany(
            f"INSERT INTO session_totals VALUES({marks}) "
            f"ON CONFLICT(session,model,price_group) DO UPDATE SET {added}",
            changed,
        )
        self.db.executemany(
            "DELETE FROM session_totals WHERE session=? AND model=? AND price_group=? AND calls=0",
            [row[:3] for row in changed if row[3] < 0],
        )

    def _refresh_reviews(self):
        """Only these sessions can have a new review call or a parent with new models."""
        sessions = set(self.touched)
        for parent in self.touched:
            sessions.update(
                child
                for (child,) in self.db.execute(
                    "SELECT session FROM session_copies WHERE parent=? AND computer=?",
                    (parent, self.computer),
                )
            )
        price_reviews(self.db, self.names, ((session, self.computer) for session in sessions))


def price_reviews(db, names, copies):
    """Fix each review call's price once its own parent's models are known and priced."""
    reviewer = names.model_ids.get(hub_prices.REVIEWER)
    if reviewer is None or not hub_prices.compared_with_parents(hub_prices.REVIEWER, names.card):
        return
    fields = ",".join("c." + field for field in COLUMNS)
    for session, computer in copies:
        calls = db.execute(
            f"SELECT {fields},p.call FROM calls c LEFT JOIN review_prices p ON p.call=c.id "
            "WHERE c.session=? AND c.computer=? AND c.model=?",
            (session, computer, reviewer),
        ).fetchall()
        if not calls:
            continue
        numbers = [
            model
            for (model,) in db.execute(
                "SELECT DISTINCT c.model FROM session_copies s JOIN calls c ON c.session=s.parent "
                "AND c.computer=s.computer WHERE s.session=? AND s.computer=? AND c.model<>?",
                (session, computer, reviewer),
            )
        ]
        db.executemany(
            "INSERT OR IGNORE INTO review_models VALUES(?)", ((number,) for number in numbers)
        )
        models = sorted(names.models[number] for number in numbers)
        for *values, priced in calls:
            if priced is not None:
                continue
            call = names.named(dict(zip(COLUMNS, values)))
            price = hub_prices.review(call, models, names.card, complete=True)
            if price is not None:
                db.execute(
                    "INSERT INTO review_prices VALUES(?,?,?,?)",
                    (call["id"], str(price[0]), str(price[1]), json.dumps(models)),
                )


def totals(db, names):
    """Work out all session totals from the calls alone."""
    result = defaultdict(lambda: [0] * (1 + len(SUMS)))

    def add(copies):
        _, total = names.share(copies)
        if total is not None:
            for index, amount in enumerate(total[1]):
                result[total[0]][index] += amount

    several = {key for (key,) in db.execute("SELECT key FROM calls GROUP BY key HAVING count(*)>1")}
    fields = ",".join(COLUMNS)
    for row in db.execute(f"SELECT {fields} FROM calls WHERE apart=0"):
        copy = dict(zip(COLUMNS, row))
        if copy["key"] not in several:
            add([names.named(copy)])
    for key in several:
        add(names.copies(key))
    return {key: tuple(sums) for key, sums in result.items()}


def adopt_card(db, card):
    """Regroup totals if a tier boundary moved, then price waiting review calls."""
    moved = [
        (json.dumps(hub_prices.thresholds(name, card)), name)
        for name, tiers in db.execute("SELECT name,tiers FROM models").fetchall()
        if json.loads(tiers) != hub_prices.thresholds(name, card)
    ]
    db.executemany("UPDATE models SET tiers=? WHERE name=?", moved)
    names = Names(db, card)
    if moved:
        regrouped = totals(db, names)
        marks = ",".join("?" * (4 + len(SUMS)))
        db.execute("DELETE FROM session_totals")
        db.executemany(
            f"INSERT INTO session_totals VALUES({marks})",
            ((*key, *sums) for key, sums in sorted(regrouped.items())),
        )
    waiting = db.execute(
        "SELECT DISTINCT session,computer FROM calls WHERE apart=1 AND model=?",
        (names.model_ids.get(hub_prices.REVIEWER),),
    ).fetchall()
    price_reviews(db, names, waiting)
    return [name for _, name in moved]
