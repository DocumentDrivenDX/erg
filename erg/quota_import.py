"""Import explicitly timestamped quota snapshots without running provider probes."""

import json
import sqlite3
from collections import Counter

from . import accounting, fizeau_quota, orca_limits, store

LINE_LIMIT = 1024 * 1024
UNKNOWN_MACHINE = "unknown"


def _label(snapshot, field):
    value = snapshot.get(field)
    if value is None or value == "":
        return None
    if not isinstance(value, str) or len(value) > 256 or not value.strip():
        raise ValueError("invalid snapshot label")
    value.encode("utf-8")
    return value


def _rows(snapshot, ts):
    if "rateLimits" in snapshot or "result" in snapshot:
        payload = snapshot.get("result", snapshot)
        if not isinstance(payload, dict):
            raise ValueError("invalid Orca snapshot")
        return orca_limits.events(payload.get("rateLimits"), ts)
    tool = snapshot.get("tool")
    windows = snapshot.get("windows")
    if (
        tool not in fizeau_quota.TOOLS
        or not isinstance(windows, list)
        or any(not isinstance(window, dict) for window in windows)
    ):
        raise ValueError("invalid tool or windows")
    rejects = []
    rows = fizeau_quota.events({tool: snapshot}, ts, rejects=rejects)
    if rejects:
        raise ValueError("invalid quota window values")
    return rows


def _snapshot(line):
    snapshot = json.loads(line.decode("utf-8"))
    if not isinstance(snapshot, dict):
        raise ValueError("quota snapshot must be an object")
    ts = snapshot.get("ts")
    if type(ts) is not int or not 1 <= ts <= fizeau_quota.RESET_UNIX_MAX:
        raise ValueError("quota snapshot requires a Unix timestamp")
    machine = _label(snapshot, "machine") or UNKNOWN_MACHINE
    project, model = _label(snapshot, "project"), _label(snapshot, "model")
    rows = _rows(snapshot, ts)
    occurrences: Counter = Counter()
    for row in rows:
        # A reset grant belongs to the account. Its own uid keeps one grant
        # from counting once per snapshot label.
        if row["window"] == "reset_history" and row["event"] == "reset_credit_granted":
            continue
        source_uid = row["uid"]
        row.update(
            uid=accounting.digest(source_uid, machine, project, model, occurrences[source_uid]),
            project=project,
            model=model,
        )
        occurrences[source_uid] += 1
    return machine, rows


def ingest(db, stream):
    """Read a binary JSONL stream. A malformed line rolls back the import."""
    count = 0
    with db:
        for index, line in enumerate(iter(lambda: stream.readline(LINE_LIMIT + 1), b""), 1):
            if len(line) > LINE_LIMIT:
                raise ValueError("quota snapshot line %d exceeds 1 MiB" % index)
            if not line.strip():
                continue
            try:
                machine, rows = _snapshot(line)
                if rows:
                    store.ingest(
                        db,
                        map(json.dumps, rows),
                        machine=machine,
                        transaction=False,
                        synced=False,
                    )
                    count += len(rows)
            except (ValueError, OverflowError, RecursionError, sqlite3.IntegrityError) as exc:
                raise ValueError("invalid quota snapshot on line %d" % index) from exc
    return count
