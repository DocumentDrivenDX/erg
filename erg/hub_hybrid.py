"""ClickHouse + SQLite hybrid HubStore implementation (ADR-005)."""

import hashlib
import json
import re
import threading
import uuid

from . import delivery_protocol, hub_calls, hub_clickhouse, hub_fields, hub_meta, hub_prices
from .hub_fields import HubError

_KINDS = hub_calls.KINDS
_USAGE_KINDS = hub_calls.USAGE_KINDS
_MAIN = hub_fields.MAIN_TOKENS
_SUMS = hub_calls.SUMS


def _call_key(tool, uid):
    return hashlib.sha256(f"{tool}\0{uid}".encode()).digest()


def _decode_batch(raw, digest, enrollment, machine, generation):
    if len(raw) > 2 * 1024 * 1024:
        raise HubError(413, "too_large")
    try:
        value = delivery_protocol.validate_batch(raw, digest)
    except delivery_protocol.BatchItemLimitError:
        raise HubError(413, "too_large") from None
    except delivery_protocol.ProtocolError as error:
        code = "upgrade_required" if str(error) == "unsupported protocol version" else "bad_request"
        raise HubError(400, code) from None
    if (
        not hub_fields.matches(hub_fields.MACHINE_ID, enrollment)
        or not hub_fields.matches(hub_fields.MACHINE_ID, machine)
        or (value["enrollment_id"], value["installation_id"]) != (enrollment, machine)
    ):
        raise HubError(403, "forbidden")
    supplied = value["destination_generation"]
    if (
        not re.fullmatch(r"[0-9]+", supplied)
        or supplied != str(generation)
        or not hub_fields.whole(generation, 1)
    ):
        raise HubError(409, "resync_required")
    return value


def _token_int(event, field):
    value = event.get(field)
    return value if type(value) is int else 0


def _is_counted(copy):
    return copy["usage_kind"] in (None, _USAGE_KINDS.index("observed")) or hub_prices.unknown(copy)


def _compute_apart(copies, model_names):
    counted_sessions = {c["session"] for c in copies if _is_counted(c)}
    if len(counted_sessions) > 1:
        return 1
    if any(model_names.get(c["model"]) == hub_prices.REVIEWER for c in copies):
        return 1
    if any((c.get(f) or 0) > hub_calls.LARGEST_SUMMED for c in copies for f in _SUMS):
        return 1
    return 0


def _row_to_copy(row):
    return dict(
        call_key=row.call_key,
        computer=row.computer,
        generation=row.generation,
        revision=row.revision,
        content_hash=row.content_hash,
        session=row.session,
        ts=row.ts,
        model=row.model,
        kind=row.kind,
        usage_kind=row.usage_kind,
        fresh_in=row.fresh_in,
        cache_read=row.cache_read,
        cache_write=row.cache_write,
        out=row.out,
        reasoning=row.reasoning,
        cache_write_5m=row.cache_write_5m,
        cache_write_1h=row.cache_write_1h,
        apart=row.apart,
    )


class HybridStore:
    """HubStore combining ClickHouse calls storage with tiny SQLite meta.db."""

    def __init__(self, meta_path, ch_client, *, card=None):
        self.meta = hub_meta.MetaStore(meta_path)
        self.ch = ch_client
        self._card = card
        self._batch_lock = threading.RLock()

    def initialize(self, card=None):
        if card is not None:
            self._card = card
        self.meta.initialize()
        self.ch.ensure_schema()

    def _fetch_copies(self, keys):
        by_key = {}
        unique = list(dict.fromkeys(keys))
        for start in range(0, len(unique), 500):
            chunk = unique[start : start + 500]
            in_expr = ",".join(f"toFixedString(unhex('{k.hex()}'),32)" for k in chunk)
            for row in self.ch.query_calls(f"call_key IN ({in_expr})"):
                by_key.setdefault(row.call_key, []).append(row)
        return by_key

    def _decode_items(self, items, machine):
        decoded = []
        for item in items:
            if "payload_json" not in item:
                raise HubError(422, "unsupported_record")
            try:
                record = delivery_protocol.reconstruct([item])
            except delivery_protocol.ProtocolError:
                raise HubError(400, "bad_request") from None
            if not isinstance(record, dict):
                raise HubError(400, "bad_request")
            event = hub_fields.validate_record(record, machine)
            decoded.append((record, event))
        return decoded

    def _preallocate_ids(self, machine, computer, decoded, closed, card):
        """Pin stable integer IDs in meta.db before ClickHouse insert without advancing cursors."""
        with self.meta.write() as db:
            if computer is None:
                row = db.execute("SELECT id FROM computers WHERE machine=?", (machine,)).fetchone()
                computer = (
                    row[0]
                    if row is not None
                    else db.execute(
                        "INSERT INTO computers(machine,generation,delivered_through) VALUES(?,0,0)",
                        (machine,),
                    ).lastrowid
                )
            sessions = {}
            models = {}
            for _rec, event in decoded:
                if event["t"] == "llm":
                    if _call_key(event["tool"], event["uid"]) in closed:
                        continue
                    sid_key = (event["tool"], event["session"])
                    if sid_key not in sessions:
                        sessions[sid_key] = self.meta.ensure_session(db, *sid_key)
                    mname = event["model"]
                    if mname not in models:
                        models[mname] = self.meta.ensure_model(db, mname, card)
                else:
                    sid_key = (event["tool"], event["session"])
                    if sid_key not in sessions:
                        sessions[sid_key] = self.meta.ensure_session(db, *sid_key)
                    parent = event.get("parent_session")
                    if parent:
                        pkey = (event["tool"], parent)
                        if pkey not in sessions:
                            sessions[pkey] = self.meta.ensure_session(db, *pkey)
            id_to_model = dict(db.execute("SELECT id,name FROM models"))
        return computer, sessions, models, id_to_model

    def _stage_events(self, db, decoded, computer, generation, closed, ch_copies):
        pending = {}
        late = [0, 0, 0, 0, 0]
        touched_sessions = set()
        for record, event in decoded:
            if event["t"] == "llm":
                key = _call_key(event["tool"], event["uid"])
                if key in closed:
                    late[0] += 1
                    for idx, field in enumerate(_MAIN, 1):
                        late[idx] += _token_int(event, field)
                    continue
                touched_sessions.add((event["tool"], event["session"]))
            record_id = record["record_id"]
            previous = pending.get(record_id)
            if previous is not None:
                before = previous[0]
            elif event["t"] == "llm":
                key = _call_key(event["tool"], event["uid"])
                mine = max(
                    (r for r in ch_copies.get(key, ()) if r.computer == computer),
                    key=lambda r: (r.generation, r.revision),
                    default=None,
                )
                before = (mine.generation, mine.revision, mine.content_hash) if mine else None
            else:
                before = self.meta.session_version(db, computer, event["tool"], event["session"])
            current = (
                generation,
                record["record_revision"],
                bytes.fromhex(record["body"]["content_hash"]),
            )
            if before and current[:2] <= before[:2]:
                if current[:2] == before[:2] and current[2] != before[2]:
                    raise HubError(409, "conflict")
                continue
            original = previous[2] if previous is not None else before
            pending[record_id] = (current, event, original)
        return list(pending.values()), late, touched_sessions

    def _build_call_rows(self, staged, computer, sessions, models, id_to_model, ch_copies):
        ch_rows = []
        session_updates = []
        reset_review_keys = []
        for version, event, original in staged:
            same = original is not None and original[2] == version[2]
            if event["t"] != "llm":
                sid = sessions[event["tool"], event["session"]]
                parent_name = event.get("parent_session")
                parent_id = sessions[event["tool"], parent_name] if parent_name else None
                session_updates.append((sid, version, parent_id, same))
                continue
            key = _call_key(event["tool"], event["uid"])
            existing = list(ch_copies.get(key, ()))
            mine = max(
                (r for r in existing if r.computer == computer),
                key=lambda r: (r.generation, r.revision),
                default=None,
            )
            ver = hub_clickhouse.version_key(version[0], version[1])
            if same and mine is not None:
                ch_rows.append(mine._replace(generation=version[0], revision=version[1], ver=ver))
                continue
            if mine is not None:
                reset_review_keys.append((key, computer))
            sid = sessions[event["tool"], event["session"]]
            model_id = models[event["model"]]
            kind = _KINDS.index(event["kind"]) if "kind" in event else None
            ukind = _USAGE_KINDS.index(event["usage_kind"]) if "usage_kind" in event else None
            new_row = hub_clickhouse.CallRow(
                call_key=key,
                computer=computer,
                generation=version[0],
                revision=version[1],
                ver=ver,
                content_hash=version[2],
                session=sid,
                ts=event["ts"],
                model=model_id,
                kind=kind,
                usage_kind=ukind,
                fresh_in=event.get("fresh_in"),
                cache_read=event.get("cache_read"),
                cache_write=event.get("cache_write"),
                out=event.get("out"),
                reasoning=event.get("reasoning"),
                cache_write_5m=event.get("cache_write_5m"),
                cache_write_1h=event.get("cache_write_1h"),
                apart=0,
            )
            others = [_row_to_copy(r) for r in existing if r.computer != computer]
            apart = _compute_apart([*others, _row_to_copy(new_row)], id_to_model)
            ch_rows.append(new_row._replace(apart=apart))
        return ch_rows, session_updates, reset_review_keys

    def _refresh_reviews(self, db, computer, touched_sids, id_to_model, card):
        reviewer = next(
            (mid for mid, name in id_to_model.items() if name == hub_prices.REVIEWER), None
        )
        if reviewer is None or not hub_prices.compared_with_parents(hub_prices.REVIEWER, card):
            return
        targets = set(touched_sids)
        for parent in list(touched_sids):
            for (child,) in db.execute(
                "SELECT session FROM session_copies WHERE parent=? AND computer=?",
                (parent, computer),
            ):
                targets.add(child)
        for sid in targets:
            rows = self.ch.query_calls(
                f"session = {int(sid)} AND computer = {int(computer)} AND model = {int(reviewer)}"
            )
            if not rows:
                continue
            parent_row = db.execute(
                "SELECT parent FROM session_copies WHERE session=? AND computer=?", (sid, computer)
            ).fetchone()
            if not parent_row or parent_row[0] is None:
                continue
            parent_models = [
                int(cols[0])
                for cols in self.ch.query_tsv(
                    f"SELECT DISTINCT model FROM {self.ch.database}.{self.ch.table} FINAL "
                    f"WHERE session = {int(parent_row[0])} AND computer = {int(computer)} "
                    f"AND model != {int(reviewer)}"
                )
            ]
            db.executemany(
                "INSERT OR IGNORE INTO review_models VALUES(?)", ((m,) for m in parent_models)
            )
            names = sorted(id_to_model[m] for m in parent_models if m in id_to_model)
            for row in rows:
                if db.execute(
                    "SELECT 1 FROM review_prices WHERE call_key=? AND computer=?",
                    (row.call_key, computer),
                ).fetchone():
                    continue
                call = dict(_row_to_copy(row), model=id_to_model[row.model])
                price = hub_prices.review(call, names, card, complete=True)
                if price is not None:
                    db.execute(
                        "INSERT INTO review_prices VALUES(?,?,?,?,?)",
                        (row.call_key, computer, str(price[0]), str(price[1]), json.dumps(names)),
                    )

    def accept_batch(self, raw, digest, *, enrollment, machine, generation, card=None):
        """Validate, insert calls to ClickHouse, then commit receipts/metadata in meta.db."""
        value = _decode_batch(raw, digest, enrollment, machine, generation)
        batch_id, items = value["batch_id"], value["items"]
        sequences = [item["delivery_seq"] for item in items]
        identity, stored_digest = uuid.UUID(batch_id).bytes, bytes.fromhex(digest)
        receipt = dict(
            protocol_version=value["protocol_version"],
            batch_id=batch_id,
            batch_sha256=digest,
            enrollment_id=enrollment,
            destination_generation=str(generation),
            state="accepted",
            accepted_delivery_seqs=sequences,
            materialized_through=sequences[-1],
            projected_through=sequences[-1],
        )
        decoded = self._decode_items(items, machine)
        active_card = card or self._card or hub_prices.load()
        with self._batch_lock:
            with self.meta.readonly() as rdb:
                computer, through = self.meta.computer_state(rdb, machine, generation)
                if self.meta.check_receipt(rdb, computer, generation, identity, stored_digest):
                    return receipt
                if sequences != list(range(through + 1, through + 1 + len(items))):
                    raise HubError(409, "resync_required")
                call_keys = [
                    _call_key(ev["tool"], ev["uid"]) for _r, ev in decoded if ev["t"] == "llm"
                ]
                closed = self.meta.closed_keys(rdb, call_keys)
                live_keys = [k for k in call_keys if k not in closed]
                ch_copies = self._fetch_copies(live_keys) if live_keys else {}
                staged, late, touched_keys = self._stage_events(
                    rdb, decoded, computer, generation, closed, ch_copies
                )
            self.meta.check_disk()
            computer, sessions, models, id_to_model = self._preallocate_ids(
                machine, computer, decoded, closed, active_card
            )
            ch_rows, session_updates, reset_reviews = self._build_call_rows(
                staged, computer, sessions, models, id_to_model, ch_copies
            )
            if ch_rows:
                self.ch.insert_calls(ch_rows, async_insert=True)
            with self.meta.write() as db:
                self.meta.ensure_computer(db, machine, generation, sequences[-1])
                self.meta.add_late(db, *late)
                for key, comp in reset_reviews:
                    db.execute(
                        "DELETE FROM review_prices WHERE call_key=? AND computer=?", (key, comp)
                    )
                touched_sids = {sessions[k] for k in touched_keys if k in sessions}
                for sid, version, parent_id, same in session_updates:
                    self.meta.upsert_session_copy(
                        db, sid, computer, version[0], version[1], version[2], parent_id, same=same
                    )
                    touched_sids.add(sid)
                self._refresh_reviews(db, computer, touched_sids, id_to_model, active_card)
                self.meta.record_receipt(
                    db, computer, generation, identity, stored_digest, sequences[0], sequences[-1]
                )
        return receipt

    def accept_work(self, records):
        return self.meta.accept_work(records)

    def delivery_status(self, machine, generation):
        return self.meta.delivery_status(machine, generation)

    def scorecard(self, start, end, card=None):
        raise NotImplementedError("HybridStore.scorecard is implemented in Job 5")

    def close_expired(self, now, card=None, *, stop=None):
        raise NotImplementedError("HybridStore.close_expired is implemented in Job 6")

    def run_daily_closing(
        self, *, now, monotonic, start_wall, start_monotonic, card=None, stop=None
    ):
        raise NotImplementedError("HybridStore.run_daily_closing is implemented in Job 6")

    def status(self, now=None):
        raise NotImplementedError("HybridStore.status is implemented in Job 6")

    def health(self):
        ch_ok = self.ch.ping()
        with self.meta.readonly() as db:
            db.execute("SELECT 1").fetchone()
        return {
            "status": "ok" if ch_ok else "degraded",
            "backend": "clickhouse-hybrid",
            "clickhouse": ch_ok,
        }

    def close(self):
        self.meta.close()
        self.ch.close()
