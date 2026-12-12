"""Send reduced observations from one ledger over the shared HTTPS transport."""

import http.client
import ipaddress
import json
import os
import re
import sqlite3
import ssl
import stat
import time
from collections import Counter
from contextlib import closing
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from urllib.parse import urlsplit

from . import delivery_client, hub_fields, store
from . import delivery_protocol as wire

CONFIG_KEYS = {
    "origin",
    "ca_file",
    "token",
    "enrollment_id",
    "installation_id",
    "destination_generation",
    "local_machine",
    "ledger",
    "state",
}
SCHEMA = """
CREATE TABLE IF NOT EXISTS hub_sender(
    id INTEGER PRIMARY KEY CHECK(id=1), binding TEXT NOT NULL,
    observed_through INTEGER NOT NULL DEFAULT 0, delivered_through INTEGER NOT NULL DEFAULT 0,
    skipped TEXT NOT NULL DEFAULT '{}', pending BLOB, pending_observed INTEGER,
    pending_delivered INTEGER, pending_skipped TEXT
);
"""


def load_config(path):
    """Read an owner-only enrollment file without following a symbolic link."""
    path = Path(path)
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as source:
        mode = os.fstat(source.fileno())
        if not stat.S_ISREG(mode.st_mode) or mode.st_uid != os.getuid() or mode.st_mode & 0o077:
            raise ValueError("hub config must be a private file owned by the current user")
        raw = source.read(65537)
    if len(raw) > 65536:
        raise ValueError("hub config is too large")
    config = wire.decode(raw)
    if (
        not isinstance(config, dict)
        or config.keys() != CONFIG_KEYS
        or any(not isinstance(value, str) or not value for value in config.values())
        or not all(
            hub_fields.matches(hub_fields.MACHINE_ID, config[key])
            for key in ("enrollment_id", "installation_id")
        )
        or not re.fullmatch(r"[1-9][0-9]{0,18}", config["destination_generation"])
        or not hub_fields.whole(int(config["destination_generation"]), 1)
        or not re.fullmatch(r"[A-Za-z0-9._~+/\-]{1,512}=*", config["token"])
    ):
        raise ValueError("invalid hub config")
    origin = delivery_client.endpoint(config["origin"])
    try:
        target = urlsplit(origin)
        if not ipaddress.ip_address(target.hostname or "").is_loopback or target.port == 0:
            raise ValueError()
    except ValueError:
        raise ValueError("hub requires a numeric loopback origin") from None
    config["origin"] = origin
    for key in ("ca_file", "ledger", "state"):
        config[key] = str((path.parent / config[key]).resolve())
    if config["ledger"] == config["state"]:
        raise ValueError("hub state must be separate from the source ledger")
    return config


def _open_state(path):
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise ValueError("hub state must be a private file owned by the current user")
    finally:
        os.close(fd)
    db = sqlite3.connect(path, timeout=30)
    try:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA synchronous=FULL")
        db.executescript(SCHEMA)
    except BaseException:
        db.close()
        raise
    return db


def _state(db):
    return db.execute("SELECT * FROM hub_sender WHERE id=1").fetchone()


def _prepare(db, config):
    envelope = {key: config[key] for key in wire.ENROLLMENT}
    binding = wire.digest(
        wire.encode([envelope, config["origin"], config["local_machine"], config["ledger"]])
    )
    with db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("INSERT OR IGNORE INTO hub_sender(id,binding) VALUES(1,?)", (binding,))
        state = _state(db)
        if state["binding"] != binding:
            raise ValueError("hub sender state belongs to a different enrollment or ledger")
        if state["pending"] is not None:
            return state
        observed = state["observed_through"]
        delivered = state["delivered_through"]
        skipped = Counter(json.loads(state["skipped"]))
        items = []
        with closing(store.open_readonly(config["ledger"])) as ledger:
            ledger.row_factory = sqlite3.Row
            for row in ledger.execute(
                "SELECT event_id,machine,kind,ts,payload,content_hash,seq FROM observations "
                "WHERE seq>? ORDER BY seq LIMIT ?",
                (observed, wire.MAX_ITEMS),
            ):
                observed = row["seq"]
                if row["machine"] != config["local_machine"]:
                    skipped["foreign_machine"] += 1
                    continue
                try:
                    record = hub_fields.reduce_observation(row, config["installation_id"])
                except hub_fields.HubError as error:
                    if error.status != 422:
                        raise
                    skipped[error.reason] += 1
                    continue
                items.extend(wire.record_items(record, delivered + len(items) + 1))
        if items:
            pending = wire.batch(envelope, items)
            db.execute(
                "UPDATE hub_sender SET pending=?,pending_observed=?,pending_delivered=?,"
                "pending_skipped=? WHERE id=1",
                (pending, observed, items[-1]["delivery_seq"], json.dumps(skipped)),
            )
        else:
            db.execute(
                "UPDATE hub_sender SET observed_through=?,skipped=? WHERE id=1",
                (observed, json.dumps(skipped)),
            )
        return _state(db)


def _accept(db, state, receipt):
    raw = state["pending"]
    batch = wire.decode(raw)
    through = state["pending_delivered"]
    expected = dict(
        protocol_version=wire.VERSION,
        batch_id=batch["batch_id"],
        batch_sha256=wire.digest(raw),
        enrollment_id=batch["enrollment_id"],
        destination_generation=batch["destination_generation"],
        state="accepted",
        accepted_delivery_seqs=[item["delivery_seq"] for item in batch["items"]],
        materialized_through=through,
        projected_through=through,
    )
    if not isinstance(receipt, dict) or any(
        key not in receipt or wire.encode(receipt[key]) != wire.encode(value)
        for key, value in expected.items()
    ):
        raise delivery_client.DeliveryError("hub receipt mismatch")
    with db:
        db.execute(
            "UPDATE hub_sender SET observed_through=pending_observed,delivered_through=pending_delivered,"
            "skipped=pending_skipped,pending=NULL,pending_observed=NULL,pending_delivered=NULL,"
            "pending_skipped=NULL WHERE id=1 AND pending=?",
            (raw,),
        )


def send(config_path):
    """Send one bounded batch, leaving unresolved bytes available for the next run."""
    config = load_config(config_path)
    context = ssl.create_default_context(cafile=config["ca_file"])
    transport = delivery_client.HTTPS(config["origin"], lambda: config["token"], context=context)
    with closing(_open_state(config["state"])) as db:
        state = _prepare(db, config)
        if state["pending"] is not None:
            raw = state["pending"]
            try:
                erg_version = version("erg")
            except PackageNotFoundError:
                erg_version = "unknown"
            try:
                receipt = transport.submit(
                    raw,
                    wire.digest(raw),
                    sent_at=int(time.time()),
                    version=erg_version,
                )
            except http.client.HTTPException:
                raise delivery_client.DeliveryError("hub unavailable") from None
            _accept(db, state, receipt)
        state = _state(db)
        return dict(
            observed_through=state["observed_through"],
            delivered_through=state["delivered_through"],
            skipped=json.loads(state["skipped"]),
        )
