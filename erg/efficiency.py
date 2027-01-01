"""Streaming efficiency scorer for Pi coding-agent session logs.

Reads Pi session JSONL (``~/.pi/agent/sessions/**/*.jsonl``) incrementally and replay-safely, and emits, per session,
derived events and a running provisional score. Standard library only. Rules first; a small-model classifier plugs in
at ``ClassifierHook`` and is not built.

    erg efficiency tail   [ROOT] --state STATE.json [--out events.jsonl]   # resume from offsets
    erg efficiency replay [ROOT] [--out events.jsonl]                       # stateless, whole corpus

ROOT defaults to the Pi session directories erg already discovers (``collect.pi_roots()``). Ported from the Atlas
scorer with identical behaviour; the method is in the Atlas methods note (docs/agent-efficiency-scorer.md).

Replay safety: each file keeps a byte offset (only newline-terminated lines are consumed) and each session keeps the set
of record ids already processed, so a truncated file, a lost state file or a second run over the same bytes counts each
record once. Events carry a deterministic ``event_id``; a crash between writing events and saving state can repeat
events, and a consumer drops them by that id.

Privacy: events hold field names, counts, durations, class labels and short hashes of arguments and results. No prompt,
command, path or tool output is ever copied into an event or the state file.

Provisional model (the starting form, weights are arbitrary until an outcome and a baseline exist):

    score = gate(outcome) x useful_actions / (W_TOKEN x ktokens + W_SECOND x active_minutes + W_INTERVENTION x interventions)
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import statistics
import sys
import tempfile
import time
from datetime import datetime
from pathlib import Path
from typing import Callable, Iterable, Optional

from . import collect

# ---- thresholds (chosen in the Atlas methods note (docs/agent-efficiency-scorer.md); the corpus that informed them is 9 sessions) ----
THRESHOLDS = {
    "repeat_k": 3,  # identical call + identical result this many times inside the window -> loop
    "repeat_window": 20,  # calls looked back over
    "edit_n": 4,  # edits to one file without the edit shrinking -> non-convergence
    "stall_floor_ms": 30_000,  # a tool is never "stalled" below this
    "stall_multiple": 20.0,  # ...and must exceed this multiple of that tool's own median duration
    "stall_min_history": 5,  # calls of that tool seen before its median is trusted (else only the floor applies)
    "noresult_ms": 60_000,  # a call with no result this long after it was issued, once a later record exists
    "idle_noresult_ms": 600_000,  # live tick: the call is this old and the session file has been silent this long
    "churn_n": 3,  # consecutive error results from the same tool
}

# Unlike units normalised by weights that are placeholders.
WEIGHTS = {"token_per_k": 1.0, "minute": 1.0, "intervention": 1.0, "cache_read_token_share": 0.1}
GATE_OPEN_PRIOR = 0.5
GATES = {"merged": 1.0, "accepted_unmerged": 1.0, "reverted": 0.0, "abandoned": 0.0}

WRITE_TOOLS = {
    "edit",
    "write",
    "multiedit",
    "multi_edit",
    "apply_patch",
    "str_replace",
    "str_replace_editor",
    "notebookedit",
}
TARGET_KEYS = ("path", "file_path", "file", "filename", "notebook_path")

CLASSES = ("productive", "retry", "waste", "loop")

# Hook for the later small-model classifier. Called with a derived feature dict (no content) for calls the rules marked
# productive or waste; may return one of CLASSES to override, or None to keep the rule's answer.
ClassifierHook = Callable[[dict], Optional[str]]


def h(value: str) -> str:
    return hashlib.sha1(value.encode("utf-8", "replace")).hexdigest()[:10]


def _ts(iso: str | None) -> float | None:
    if not iso:
        return None
    try:
        return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp() * 1000
    except ValueError:
        return None


def _result_text(content) -> str:
    if isinstance(content, str):
        return content
    return "".join(b.get("text", "") for b in content or [] if isinstance(b, dict))


def _target(tool: str, args: object) -> tuple[str, int]:
    """(hash of the call's target, size of its arguments). Never returns content."""
    args = args if isinstance(args, dict) else {}
    size = len(json.dumps(args, sort_keys=True))
    for k in TARGET_KEYS:
        if isinstance(args.get(k), str):
            return h(args[k]), size
    cmd = args.get("command")
    if isinstance(cmd, str):
        return h(" ".join(cmd.split())), size
    return h(json.dumps(args, sort_keys=True)), size


class Session:
    """Running state for one session. Serialisable (``to_dict``/``from_dict``); holds hashes and numbers only."""

    def __init__(self, key: str):
        self.d = {
            "key": key,
            "id": None,
            "cwd": None,
            "provider": None,
            "model": None,
            "first_ts": None,
            "last_ts": None,
            "seen": [],
            "turns": 0,
            "user_msgs": 0,
            "tok": {"input": 0, "output": 0, "reasoning": 0, "cacheRead": 0, "cacheWrite": 0},
            "cost": 0.0,
            "cost_from_provider": 0,
            "model_ms": 0,
            "tool_ms": 0,
            "calls": {c: 0 for c in CLASSES},
            "n_calls": 0,
            "errors": 0,
            "pending": {},
            "window": [],
            "failed": [],
            "edits": {},
            "err_run": {"tool": None, "n": 0},
            "flags": {},
            "flagged": [],
            "models": [],
        }
        self._seen_set: set[str] | None = None

    # -- persistence --
    def to_dict(self) -> dict:
        return self.d

    @classmethod
    def from_dict(cls, d: dict) -> "Session":
        s = cls(d["key"])
        s.d.update(d)
        return s

    def seen(self, rid: str) -> bool:
        if self._seen_set is None:
            self._seen_set = set(self.d["seen"])
        if rid in self._seen_set:
            return True
        self._seen_set.add(rid)
        self.d["seen"].append(rid)
        return False


class Scorer:
    def __init__(
        self,
        thresholds: dict | None = None,
        prices: dict | None = None,
        hook: ClassifierHook | None = None,
        state: dict | None = None,
    ):
        self.t = {**THRESHOLDS, **(thresholds or {})}
        self.prices = prices or {}
        self.hook = hook
        state = state or {}
        self.files: dict[str, dict] = state.get("files", {})
        self.sessions: dict[str, Session] = {
            k: Session.from_dict(v) for k, v in state.get("sessions", {}).items()
        }
        self.tool_ms: dict[str, list[int]] = state.get("tool_ms", {})
        self.outcomes: dict[str, str] = state.get(
            "outcomes", {}
        )  # session id -> terminal outcome, when known

    # ------------------------------------------------------------------ state
    def state(self) -> dict:
        return {
            "version": 1,
            "files": self.files,
            "sessions": {k: s.to_dict() for k, s in self.sessions.items()},
            "tool_ms": self.tool_ms,
            "outcomes": self.outcomes,
        }

    def save(self, path: Path) -> None:
        fd, tmp = tempfile.mkstemp(dir=str(path.parent), prefix=path.name, suffix=".tmp")
        with os.fdopen(fd, "w") as f:
            json.dump(self.state(), f)
        os.replace(tmp, path)

    # ------------------------------------------------------------------ tailing
    def poll(self, root: Path, now_ms: float | None = None) -> list[dict]:
        """Read every new complete line under root once; return the events. Idempotent across calls.

        `now_ms` is the wall clock in live use: it flags calls that never got a result in sessions that have gone idle, and
        a score event is emitted for any session that gained a flag or whose outcome changed since its last score."""
        events: list[dict] = []
        touched_keys: set[str] = set()
        for p in sorted(root.rglob("*.jsonl")):
            events += self.poll_file(p, now_ms, touched_keys)
        for key, s in self.sessions.items():
            if key in touched_keys:
                continue
            extra = self.tick(s, now_ms) if now_ms else []
            if extra or self._outcome_changed(s):
                events += extra
                events.append(self.score_event(s))
        return events

    def _outcome_changed(self, s: Session) -> bool:
        return self._terminal(s) != s.d.get("scored_outcome")

    def _terminal(self, s: Session) -> str | None:
        o = self.outcomes.get(s.d["id"] or s.d["key"])
        return o if o in GATES else None

    def poll_file(
        self, path: Path, now_ms: float | None = None, touched_keys: set | None = None
    ) -> list[dict]:
        meta = self.files.setdefault(str(path), {"offset": 0, "size": 0})
        size = path.stat().st_size
        if size < meta["offset"]:
            meta["offset"] = (
                0  # truncated or rewritten: re-read; the per-session seen-set keeps counts exact
            )
        events: list[dict] = []
        touched: dict[str, Session] = {}
        with open(path, "rb") as f:
            f.seek(meta["offset"])
            data = f.read()
        end = data.rfind(b"\n")
        if end < 0:
            meta["size"] = size
            return events
        pos = 0
        for raw in data[: end + 1].splitlines(keepends=True):
            at = meta["offset"] + pos
            pos += len(raw)
            if not raw.strip():
                continue
            try:
                rec = json.loads(raw)
            except ValueError:
                events.append(
                    {
                        "kind": "bad_record",
                        "file": h(str(path)),
                        "event_id": f"{h(str(path))}:bad:{at}",
                    }
                )
                continue
            if not isinstance(rec, dict):
                continue
            s = self.sessions.setdefault(str(path), Session(str(path)))
            events += self.feed(s, rec)
            touched[s.d["key"]] = s
        meta["offset"] += end + 1
        meta["size"] = size
        for s in touched.values():
            events += self.tick(s, now_ms or s.d["last_ts"])
            events.append(self.score_event(s))
            if touched_keys is not None:
                touched_keys.add(s.d["key"])
        return events

    # ------------------------------------------------------------------ one record
    def feed(self, s: Session, rec: dict) -> list[dict]:
        d = s.d
        typ = rec.get("type")
        # records without an id are deduplicated by a hash of their content
        rid = rec.get("id") or ("h" + h(json.dumps(rec, sort_keys=True)))
        if typ != "session" and s.seen(rid):
            return []
        ts = _ts(rec.get("timestamp"))
        if ts is not None:
            d["first_ts"] = ts if d["first_ts"] is None else min(d["first_ts"], ts)
            d["last_ts"] = ts if d["last_ts"] is None else max(d["last_ts"], ts)
        ev: list[dict] = []
        if typ == "session":
            if d["id"] is None:
                d["id"], d["cwd"] = rec.get("id"), rec.get("cwd")
                ev.append(
                    {
                        "kind": "session_start",
                        "session": rec.get("id"),
                        "event_id": f"{rec.get('id')}:start",
                        "version": rec.get("version"),
                        "ts": ts,
                    }
                )
            return ev
        if typ == "model_change":
            d["provider"], d["model"] = rec.get("provider"), rec.get("modelId")
            return ev
        if typ != "message":
            return ev
        m = rec.get("message") or {}
        role = m.get("role")
        if role == "user":
            d["user_msgs"] += 1
            ev += self.flag_unanswered(s, ts, rid)
        elif role == "assistant":
            ev += self.flag_unanswered(s, ts, rid)
            ev += self.on_assistant(s, rec, m, ts)
        elif role == "toolResult":
            ev += self.on_result(s, rec, m, ts)
        return ev

    def on_assistant(self, s: Session, rec: dict, m: dict, ts) -> list[dict]:
        d = s.d
        sid = d["id"] or d["key"]
        u = m.get("usage") or {}
        tok = {
            k: int(u.get(k) or 0)
            for k in ("input", "output", "reasoning", "cacheRead", "cacheWrite")
        }
        for k, v in tok.items():
            d["tok"][k] += v
        cost = self._cost(m, u, tok)
        d["cost"] += cost
        d["cost_from_provider"] += 1 if (u.get("cost") or {}).get("totalFromProvider") else 0
        dur = int(m.get("durationMs") or 0)
        d["model_ms"] += dur
        d["turns"] += 1
        model = m.get("model") or d["model"]
        if model and model not in d["models"]:
            d["models"].append(model)
        denom = tok["cacheRead"] + tok["cacheWrite"] + tok["input"]
        calls = [
            b for b in m.get("content") or [] if isinstance(b, dict) and b.get("type") == "toolCall"
        ]
        for b in calls:
            tool = b.get("name") or "?"
            thash, size = _target(tool, b.get("arguments"))
            d["pending"][b.get("id")] = {
                "tool": tool,
                "thash": thash,
                "size": size,
                "ts": ts,
                "turn": d["turns"],
            }
        return [
            {
                "kind": "turn",
                "event_id": f"{sid}:{rec.get('id')}:turn",
                "session": sid,
                "ts": ts,
                "turn": d["turns"],
                "provider": m.get("provider"),
                "model": model,
                "stop": m.get("stopReason"),
                "model_ms": dur,
                "tokens": {**tok, "reasoning_is_subset_of_output": True},
                "cost": round(cost, 6),
                "cache_hit_rate": round(tok["cacheRead"] / denom, 4) if denom else None,
                "tool_calls": len(calls),
            }
        ]

    def _cost(self, m: dict, u: dict, tok: dict) -> float:
        p = self.prices.get(m.get("model") or "")
        if p:  # recompute from a price table (USD per million tokens); provider cost is an approximation
            return (
                tok["input"] * p.get("input", 0)
                + tok["output"] * p.get("output", 0)
                + tok["cacheRead"] * p.get("cacheRead", 0)
                + tok["cacheWrite"] * p.get("cacheWrite", 0)
            ) / 1e6
        return float((u.get("cost") or {}).get("total") or 0.0)

    def on_result(self, s: Session, rec: dict, m: dict, ts) -> list[dict]:
        d, t = s.d, self.t
        sid = d["id"] or d["key"]
        call = d["pending"].pop(m.get("toolCallId"), None)
        tool = m.get("toolName") or (call or {}).get("tool") or "?"
        dur = int(m.get("durationMs") or 0)
        err = bool(m.get("isError"))
        text = _result_text(m.get("content"))
        rhash = h(text)
        thash = (call or {}).get("thash") or h(tool)
        ev: list[dict] = []
        d["tool_ms"] += dur
        d["n_calls"] += 1
        d["errors"] += 1 if err else 0
        key = [tool, thash, rhash]

        # -- class (rules; see the Atlas methods note (docs/agent-efficiency-scorer.md))
        reason = "ok"
        win = d["window"][-t["repeat_window"] :]
        repeats = sum(1 for w in win if w == key) + 1
        if repeats >= t["repeat_k"]:
            cls, reason = "loop", "identical_repeat"
        elif [tool, thash] in d["failed"]:
            cls, reason = "retry", "same_target_after_failure"
        elif err:
            cls, reason = "waste", "failed"
        elif repeats >= 2:
            cls, reason = "waste", "redundant_repeat"
        else:
            cls = "productive"
        if self.hook and cls in ("productive", "waste"):
            over = self.hook(
                {
                    "tool": tool,
                    "class": cls,
                    "reason": reason,
                    "is_error": err,
                    "duration_ms": dur,
                    "repeats": repeats,
                    "result_len": len(text),
                    "turn": (call or {}).get("turn"),
                }
            )
            if over in CLASSES:
                cls, reason = over, "hook"
        d["window"].append(key)
        d["window"] = d["window"][-t["repeat_window"] :]
        if err:
            if [tool, thash] not in d["failed"]:
                d["failed"].append([tool, thash])
        elif [tool, thash] in d["failed"]:
            d["failed"].remove([tool, thash])
        d["calls"][cls] += 1
        idx = d["n_calls"]
        ev.append(
            {
                "kind": "call",
                "event_id": f"{sid}:{rec.get('id')}:call",
                "session": sid,
                "ts": ts,
                "call": idx,
                "tool": tool,
                "class": cls,
                "reason": reason,
                "is_error": err,
                "duration_ms": dur,
                "target": thash,
                "result": rhash,
                "result_len": len(text),
            }
        )

        # -- detectors
        if repeats == t["repeat_k"]:
            ev.append(self.flag(s, "identical_repeat", rec, idx, repeats=repeats, tool=tool))
        # error churn
        run = d["err_run"]
        if err and run["tool"] == tool:
            run["n"] += 1
        elif err:
            run.update(tool=tool, n=1)
        else:
            run.update(tool=None, n=0)
        if err and run["n"] == t["churn_n"]:
            ev.append(self.flag(s, "error_churn", rec, idx, run=run["n"], tool=tool))
        # stalled tool: against the tool's own median from calls already seen, and an absolute floor
        hist = self.tool_ms.setdefault(tool, [])
        med = statistics.median(hist) if len(hist) >= t["stall_min_history"] else None
        over_mult = med is None or dur > t["stall_multiple"] * max(med, 1)
        if dur >= t["stall_floor_ms"] and over_mult:
            ev.append(
                self.flag(s, "stalled_tool", rec, idx, duration_ms=dur, median_ms=med, tool=tool)
            )
        hist.append(dur)
        del hist[:-200]
        # non-converging edits to one file
        if tool.lower() in WRITE_TOOLS and call:
            eds = d["edits"].setdefault(thash, [])
            eds.append(call["size"])
            if len(eds) >= t["edit_n"] and eds[-1] >= min(eds[:-1]):
                ev.append(self.flag(s, "edit_nonconvergence", rec, idx, edits=len(eds), tool=tool))
        return ev

    # -- no-result detection ------------------------------------------------
    def flag_unanswered(self, s: Session, ts, rid: str) -> list[dict]:
        """A later user or assistant record while a call still has no result: that call is abandoned."""
        d = s.d
        out = []
        for cid, c in list(d["pending"].items()):
            if ts is not None and c["ts"] is not None and ts - c["ts"] >= self.t["noresult_ms"]:
                d["pending"].pop(cid)
                if not c.get("flagged"):
                    out.append(
                        self.flag(
                            s,
                            "no_result",
                            {"id": cid},
                            None,
                            tool=c["tool"],
                            waited_ms=int(ts - c["ts"]),
                        )
                    )
        return out

    def tick(self, s: Session, now_ms) -> list[dict]:
        """Live use: flag, once, a call with no result while the session file has been silent a long time. The call stays
        pending, so a slow command that finishes later still gets its class and target."""
        d, out = s.d, []
        if not now_ms or d["last_ts"] is None or now_ms - d["last_ts"] < self.t["idle_noresult_ms"]:
            return out
        for cid, c in d["pending"].items():
            if (
                not c.get("flagged")
                and c["ts"] is not None
                and now_ms - c["ts"] >= self.t["idle_noresult_ms"]
            ):
                c["flagged"] = True
                out.append(
                    self.flag(
                        s,
                        "no_result",
                        {"id": cid},
                        None,
                        tool=c["tool"],
                        waited_ms=int(now_ms - c["ts"]),
                    )
                )
        return out

    def flag(self, s: Session, name: str, rec: dict, call_idx, **detail) -> dict:
        d = s.d
        sid = d["id"] or d["key"]
        d["flags"][name] = d["flags"].get(name, 0) + 1
        return {
            "kind": "flag",
            "event_id": f"{sid}:{rec.get('id')}:{name}",
            "session": sid,
            "flag": name,
            "call": call_idx,
            **detail,
        }

    # ------------------------------------------------------------------ score
    def cost_units(self, s: Session) -> dict:
        d, w = s.d, WEIGHTS
        tk = d["tok"]
        ktok = (
            tk["input"]
            + tk["output"]
            + tk["cacheWrite"]
            + w["cache_read_token_share"] * tk["cacheRead"]
        ) / 1000
        minutes = (d["model_ms"] + d["tool_ms"]) / 60000
        interventions = max(
            d["user_msgs"] - 1, 0
        )  # every user message after the task statement, a proxy for correction
        return {
            "ktokens": round(ktok, 3),
            "active_minutes": round(minutes, 3),
            "interventions": interventions,
            "cost": w["token_per_k"] * ktok
            + w["minute"] * minutes
            + w["intervention"] * interventions,
        }

    def score_event(self, s: Session) -> dict:
        d = s.d
        sid = d["id"] or d["key"]
        cu = self.cost_units(s)
        useful = d["calls"]["productive"]
        raw = useful / cu["cost"] if cu["cost"] > 0 else None
        outcome = self._terminal(
            s
        )  # only a key of GATES is terminal; anything else leaves the score provisional
        d["scored_outcome"] = outcome
        gate = GATES[outcome] if outcome else GATE_OPEN_PRIOR
        tk = d["tok"]
        denom = tk["cacheRead"] + tk["cacheWrite"] + tk["input"]
        wall = (
            (d["last_ts"] - d["first_ts"]) / 1000
            if d["first_ts"] is not None and d["last_ts"] is not None
            else None
        )
        return {
            "kind": "score",
            "event_id": f"{sid}:score:{d['turns']}:{d['n_calls']}:{sum(d['flags'].values())}:{outcome or 'open'}",
            "session": sid,
            "provisional": outcome is None,
            "outcome": outcome or "open",
            "useful_actions": useful,
            "calls": dict(d["calls"]),
            "n_calls": d["n_calls"],
            "turns": d["turns"],
            "tokens": dict(tk),
            "cost_usd": round(d["cost"], 6),
            "cache_hit_rate": round(tk["cacheRead"] / denom, 4) if denom else None,
            "model_s": round(d["model_ms"] / 1000, 2),
            "tool_s": round(d["tool_ms"] / 1000, 2),
            "wall_s": round(wall, 2) if wall is not None else None,
            "cost_units": cu,
            "flags": dict(d["flags"]),
            "score_raw": round(raw, 4) if raw is not None else None,
            "score": round(gate * raw, 4) if raw is not None else None,
            "band": [0.0, round(raw, 4)] if raw is not None and outcome is None else None,
            "gate": gate,
        }

    def summaries(self) -> list[dict]:
        return [self.score_event(s) for s in self.sessions.values()]


# ---------------------------------------------------------------------- CLI
def _emit(events: Iterable[dict], out) -> int:
    n = 0
    for e in events:
        out.write(json.dumps(e, sort_keys=True) + "\n")
        n += 1
    out.flush()
    return n


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("tail", "replay"):
        p = sub.add_parser(name)
        p.add_argument(
            "root", type=Path, nargs="?", help="default: erg's discovered Pi session directories"
        )
        p.add_argument("--out", type=Path)
        p.add_argument(
            "--prices",
            type=Path,
            help="JSON {model: {input, output, cacheRead, cacheWrite}} in USD per million tokens",
        )
        p.add_argument(
            "--outcomes",
            type=Path,
            help="JSON {session id: merged|accepted_unmerged|reverted|abandoned}",
        )
        if name == "tail":
            p.add_argument("--state", type=Path, required=True)
            p.add_argument(
                "--interval", type=float, default=0, help="seconds between polls; 0 polls once"
            )
    a = ap.parse_args(argv)
    prices = json.loads(a.prices.read_text()) if a.prices else None
    state = json.loads(a.state.read_text()) if a.cmd == "tail" and a.state.exists() else None
    sc = Scorer(prices=prices, state=state)
    if a.outcomes:
        sc.outcomes.update(json.loads(a.outcomes.read_text()))
    out = open(a.out, "a") if a.out else sys.stdout
    roots = [a.root] if a.root else [Path(r) for r in collect.pi_roots() if os.path.isdir(r)]
    while True:
        n = sum(
            _emit(sc.poll(r, time.time() * 1000 if a.cmd == "tail" else None), out) for r in roots
        )
        if a.cmd == "tail":
            sc.save(a.state)
        if a.cmd == "replay" or not a.interval:
            print(f"{len(sc.sessions)} sessions, {n} events", file=sys.stderr)
            if a.out:
                out.close()
            return 0
        time.sleep(a.interval)


if __name__ == "__main__":
    raise SystemExit(main())
