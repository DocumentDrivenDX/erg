"""Metadata-only readers for locally installed Grok and Antigravity CLIs."""

import hashlib
import json
import os
import re
import sqlite3
import stat
from contextlib import ExitStack, closing, contextmanager, suppress
from pathlib import Path
from typing import Dict, List, NamedTuple, Optional, Tuple

from . import collect

MIB = 1024 * 1024
SUMMARY_LIMIT = 4 * MIB
USAGE_LIMIT = 16 * MIB
HISTORY_LIMIT = 16 * MIB
LINE_LIMIT = MIB
INDEX_LIMIT = 128 * MIB
BAD_RECORD = (ValueError, TypeError, OverflowError, RecursionError)
SOURCE_ERRORS = BAD_RECORD + (OSError, sqlite3.Error)
GROK_COUNTERS = {
    "summary_in": "inputTokens",
    "summary_out": "outputTokens",
    "summary_cache_read": "cachedReadTokens",
    "summary_cache_write": "cacheCreationTokens",
}


class SkippedSource(ValueError):
    """A source crossed a path, file type, or size limit."""


def real_root(path):
    try:
        return path.resolve()
    except RuntimeError:
        raise SkippedSource from None


def verified_path(path, root, directory=False, limit=0):
    try:
        resolved = path.resolve()
        resolved.relative_to(root)
    except (ValueError, RuntimeError):
        raise SkippedSource from None
    info = resolved.stat()
    if directory:
        if not stat.S_ISDIR(info.st_mode):
            raise SkippedSource
    elif not stat.S_ISREG(info.st_mode) or info.st_size > limit:
        raise SkippedSource
    return resolved


@contextmanager
def open_source(path, root, limit):
    resolved = verified_path(path, root, limit=limit)
    parts = resolved.relative_to(root).parts
    directory_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    with ExitStack() as stack:
        parent = os.open(root, directory_flags)
        stack.callback(os.close, parent)
        for part in parts[:-1]:
            parent = os.open(part, directory_flags, dir_fd=parent)
            stack.callback(os.close, parent)
        fd = os.open(parts[-1], os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=parent)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size > limit:
            raise SkippedSource
        yield stream


class Scan:
    def __init__(self):
        self.files = self.errors = self.skipped = 0

    @contextmanager
    def source(self):
        try:
            yield
        except SkippedSource:
            self.skipped += 1
        except FileNotFoundError:
            pass
        except SOURCE_ERRORS:
            self.errors += 1

    def status(self, tool, detail):
        collect.source_status(
            tool,
            "",
            self.files,
            self.errors,
            skipped=self.skipped,
            detail="%s Skipped unsafe or oversized files, directories and lines: %d."
            % (detail, self.skipped),
        )


def grok_root():
    return (
        Path(os.environ.get("GROK_HOME") or Path(collect.HOME, ".grok")).expanduser() / "sessions"
    )


def agy_indexes():
    gemini = Path(
        os.environ.get("ANTIGRAVITY_GEMINI_DIR") or Path(collect.HOME, ".gemini")
    ).expanduser()
    paths = [gemini / name for name in ("antigravity-cli", "antigravity")]
    if os.environ.get("ANTIGRAVITY_APP_DATA_DIR"):
        paths.insert(0, Path(os.environ["ANTIGRAVITY_APP_DATA_DIR"]).expanduser())
    return list(dict.fromkeys(p.absolute() / "conversation_summaries.db" for p in paths))


def read_object(path, root, limit):
    with open_source(path, root, limit) as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise SkippedSource
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise ValueError("expected a JSON object")
    return value


def utf8_text(value, required=False):
    if value is None and not required:
        return ""
    if not isinstance(value, str) or (required and not value):
        raise ValueError("invalid text field")
    value.encode("utf-8")
    return value


def session_time(value):
    if not isinstance(value, (int, float, str)) or isinstance(value, bool):
        return None
    stamp = collect.parse_ts(value)
    # Bound timestamps to the portable ISO range and SQLite's integer domain.
    return stamp if stamp is not None and 0 < stamp <= 253402300799 else None


def grok_summary(data):
    info = data.get("info")
    if not isinstance(info, dict):
        raise ValueError("invalid session header")
    sid = utf8_text(info.get("id"), required=True)
    start = session_time(data.get("created_at"))
    last = max(
        start or 0,
        session_time(data.get("updated_at")) or 0,
        session_time(data.get("last_active_at")) or 0,
    )
    if not last:
        raise ValueError("missing session time")
    return collect.session_record(
        "grok",
        sid,
        start or last,
        utf8_text(info.get("cwd")),
        last_ts=last,
        surface="cli",
        parent_session=utf8_text(data.get("parent_session_id")),
        usage_status="unknown",
    )


def grok_instant(value) -> Optional[Tuple[int, int]]:
    seconds = session_time(value)
    if seconds is None:
        return None
    if isinstance(value, str):
        fraction = re.search(r"[T ]\d{2}:\d{2}:\d{2}\.(\d+)", value)
        return seconds, int(fraction[1][:9].ljust(9, "0")) if fraction else 0
    if isinstance(value, (int, float)):
        stamp = value / 1000 if value > 1e11 else value
        return seconds, round((stamp - seconds) * 1e9)
    return None


class GrokTurn(NamedTuple):
    signature: bytes
    counters: Dict[str, int]
    ended_at: Optional[Tuple[int, int]]


class GrokUsage(NamedTuple):
    counters: Dict[str, int]
    turns: List[GrokTurn]
    fork_created: Optional[Tuple[int, int]]


def grok_counters(data) -> Dict[str, int]:
    if not isinstance(data, dict) or not {"inputTokens", "outputTokens"}.issubset(data):
        raise ValueError("missing usage counters")
    counters = {}
    for key in (*GROK_COUNTERS.values(), "reasoningTokens", "totalTokens"):
        value = data.get(key)
        if value is None and key not in ("inputTokens", "outputTokens"):
            continue
        if type(value) is not int or not 0 <= value < 2**63:
            raise ValueError("invalid usage counter")
        counters[key] = value
    input_tokens, output = counters["inputTokens"], counters["outputTokens"]
    cached = counters.get("cachedReadTokens", 0) + counters.get("cacheCreationTokens", 0)
    total = counters.get("totalTokens")
    if cached > input_tokens or (total is not None and total != input_tokens + output):
        raise ValueError("inconsistent usage counters")
    if total is None and counters.get("cacheCreationTokens"):
        raise ValueError("cache creation inclusion unverified")
    return counters


def grok_usage(data, sid, fork_created=None) -> Optional[GrokUsage]:
    if data.get("sessionId") != sid:
        raise ValueError("usage does not match session")
    turns = data.get("turns")
    if not isinstance(turns, list) or not turns:
        return None
    try:
        totals = grok_counters(data.get("session"))
        records = []
        for turn in turns:
            counters = grok_counters(turn)
            # Hash the complete JSON record so matching accounts for turn identity
            # and metadata as well as counters. Only the digest stays in memory.
            encoded = json.dumps(turn, sort_keys=True, separators=(",", ":")).encode()
            records.append(
                GrokTurn(
                    hashlib.sha256(encoded).digest(), counters, grok_instant(turn.get("endedAt"))
                )
            )
        for field, total in totals.items():
            if not all(field in turn.counters for turn in records):
                return None
            if sum(turn.counters[field] for turn in records) != total:
                return None
        return GrokUsage(totals, records, fork_created)
    except ValueError:
        return None


def grok_session_usage(usage, parent_usage=None):
    inherited = []
    if parent_usage is not None:
        for turn, parent_turn in zip(usage.turns, parent_usage.turns):
            if turn.signature != parent_turn.signature:
                break
            inherited.append(turn)
        if not inherited:
            return {}
        if usage.fork_created is not None and any(
            turn.ended_at is not None and turn.ended_at < usage.fork_created
            for turn in usage.turns[len(inherited) :]
        ):
            return {}
    counters = {
        field: usage.counters[key] - sum(turn.counters[key] for turn in inherited)
        if key in usage.counters
        else None
        for field, key in GROK_COUNTERS.items()
    }
    fresh = counters["summary_in"]
    cache_read, cache_write = counters["summary_cache_read"], counters["summary_cache_write"]
    counters["summary_in"] = (
        fresh - cache_read - cache_write
        if fresh is not None and cache_read is not None and cache_write is not None
        else None
    )
    return dict(counters, usage_status="summary_only")


def resolve_grok_usage(rows, snapshots):
    resolved = {}
    for sid in snapshots:
        chain = []
        visited = set()
        current = sid
        while current in snapshots and current not in resolved and current not in visited:
            visited.add(current)
            chain.append(current)
            current = rows[current]["parent_session"]
        for current in reversed(chain):
            row = rows[current]
            usage = snapshots[current]
            parent = row["parent_session"]
            if usage is None:
                result = {}
            elif not parent:
                result = grok_session_usage(usage)
            elif parent not in snapshots or (parent in resolved and resolved[parent] is None):
                # Missing parent evidence makes the comparison unavailable.
                result = None
            elif not resolved.get(parent):
                # Rejected parent evidence or a cycle in the observed ancestry.
                result = {}
            else:
                result = grok_session_usage(usage, snapshots[parent])
            resolved[current] = result
            if result is not None:
                row.update(result, grok_usage_checked=True)


def prompt_lines(stream, scan):
    remaining = HISTORY_LIMIT + 1
    oversized = False
    while remaining:
        line = stream.readline(min(LINE_LIMIT + 1, remaining))
        if not line:
            return
        remaining -= len(line)
        if not remaining:
            raise SkippedSource
        if oversized:
            oversized = not line.endswith(b"\n")
        elif len(line) > LINE_LIMIT:
            scan.skipped += 1
            oversized = not line.endswith(b"\n")
        else:
            yield line


def grok_prompts(project, root, sessions, scan):
    with open_source(project / "prompt_history.jsonl", root, HISTORY_LIMIT) as stream:
        scan.files += 1
        for line in prompt_lines(stream, scan):
            with scan.source():
                entry = json.loads(line)
                if not isinstance(entry, dict):
                    raise ValueError("invalid prompt record")
                sid = utf8_text(entry.get("session_id"), required=True)
                ts = session_time(entry.get("timestamp"))
                if ts is None:
                    raise ValueError("missing session time")
                row = sessions.setdefault(
                    sid,
                    collect.session_record(
                        "grok",
                        sid,
                        ts,
                        last_ts=ts,
                        surface="cli",
                        usage_status="unknown",
                    ),
                )
                row["ts"] = min(row["ts"], ts)
                row["last_ts"] = max(row["last_ts"], ts)


def grok_native(folder, root, rows, snapshots, scan):
    # Check directories before reading their contents, including linked folders.
    folder = verified_path(folder, root, directory=True)
    raw = read_object(folder / "summary.json", root, SUMMARY_LIMIT)
    scan.files += 1
    row = grok_summary(raw)
    usage = None
    checked = False
    with scan.source():
        usage = grok_usage(
            read_object(folder / "usage.json", root, USAGE_LIMIT),
            row["session"],
            grok_instant(raw.get("created_at")),
        )
        checked = True
    sid = row["session"]
    previous = rows.get(sid)
    if previous is None or (row["last_ts"], usage is not None, checked) > (
        previous["last_ts"],
        snapshots.get(sid) is not None,
        sid in snapshots,
    ):
        rows[sid] = row
        if checked:
            snapshots[sid] = usage
        else:
            snapshots.pop(sid, None)


def collect_grok():
    scan = Scan()
    rows, prompts, snapshots = {}, {}, {}
    with scan.source():
        root = real_root(grok_root())
        for child in root.iterdir():
            # Only directory entries and links can name a project.
            if not child.is_symlink() and not child.is_dir():
                continue
            with scan.source():
                project = verified_path(child, root, directory=True)
                for folder in project.iterdir():
                    if folder.is_symlink() or folder.is_dir():
                        with scan.source():
                            grok_native(folder, root, rows, snapshots, scan)
                with scan.source():
                    grok_prompts(project, root, prompts, scan)
    resolve_grok_usage(rows, snapshots)
    for sid, row in prompts.items():
        rows.setdefault(sid, row)
    for row in rows.values():
        collect.emit(row)
    scan.status("grok", "Session summaries, usage totals and legacy prompt timestamps.")
    return scan.skipped


def agy_session(sid, last_input, modified, parent):
    sid = utf8_text(sid, required=True)
    parent = utf8_text(parent)
    last_input = session_time(last_input)
    last = session_time(modified) or last_input
    if last is None:
        raise ValueError("missing activity time")
    return collect.session_record(
        "agy",
        sid,
        min(last, last_input or last),
        last_ts=last,
        parent_session=parent,
        surface="cli",
        usage_status="unknown",
        provenance_override="antigravity_index",
    )


def collect_agy():
    scan = Scan()
    seen = set()
    for path in agy_indexes():
        with scan.source():
            root = real_root(path.parent)
            resolved = verified_path(path, root, limit=INDEX_LIMIT)
            for suffix in ("-wal", "-shm", "-journal"):
                with suppress(FileNotFoundError):
                    verified_path(
                        resolved.with_name(resolved.name + suffix), root, limit=INDEX_LIMIT
                    )
            scan.files += 1
            with closing(sqlite3.connect(resolved.as_uri() + "?mode=ro", uri=True)) as db:
                db.text_factory = lambda data: data.decode("utf-8", "surrogateescape")
                rows = db.execute(
                    """SELECT conversation_id,last_user_input_time,last_modified_time,
                              parent_conversation_id FROM conversation_summaries"""
                )
                for values in rows:
                    with scan.source():
                        row = agy_session(*values)
                        if row["session"] not in seen:
                            seen.add(row["session"])
                            collect.emit(row)
    scan.status("agy", "Conversation index timestamps. Creation time and usage are unavailable.")
    return scan.skipped
