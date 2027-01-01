"""Threshold calibration for the streaming scorer (erg/efficiency.py).

    erg efficiency calibrate ROOT --labels LABELS.json

Two corpora, kept apart in the report:

1. REAL: every Pi session under ROOT replayed, scored against hand labels in the labels file. Labels are per call
   (`loop`, `stall`, `fine`) and per session, keyed by the first ten hex characters of the SHA-1 of the session id and
   the call ordinal, so the file holds no path or text. The real corpus is tiny and, at the time of writing, holds no
   positives, so it can bound false positives and nothing else.
2. SYNTHETIC: seeded sessions built from the record schema with injected loops and stalls, labelled by construction.
   Only a sensitivity check of the rules on the author's own assumptions, not evidence that the thresholds are right.

Precision = TP / (TP + FP) and recall = TP / (TP + FN) per label over calls. `n/a` means the denominator is zero.
"""

from __future__ import annotations

import argparse
import itertools
import json
import random
from pathlib import Path

from . import efficiency as ae

T0 = 1_780_000_000_000


# ------------------------------------------------------------------ synthetic records (schema only, no real content)
class Builder:
    def __init__(self, sid: str):
        self.sid, self.n, self.ts, self.recs, self.labels, self.k = sid, 0, T0, [], {}, 0
        self.recs.append(
            {
                "type": "session",
                "id": sid,
                "version": 3,
                "cwd": "/synthetic/repo",
                "timestamp": self.iso(),
            }
        )

    def iso(self) -> str:
        from datetime import datetime, timezone

        return (
            datetime.fromtimestamp(self.ts / 1000, timezone.utc).isoformat().replace("+00:00", "Z")
        )

    def rid(self) -> str:
        self.n += 1
        return f"r{self.n:04d}"

    def call(self, tool: str, args: dict, result: str, *, err=False, dur=50, label="fine"):
        self.k += 1
        cid = f"c{self.k}"
        self.ts += 1000
        usage = {
            "input": 500,
            "output": 80,
            "cacheRead": 4000,
            "cacheWrite": 0,
            "reasoning": 0,
            "totalTokens": 4580,
            "cost": {"total": 0.0, "totalFromProvider": False},
        }
        self.recs.append(
            {
                "type": "message",
                "id": self.rid(),
                "timestamp": self.iso(),
                "message": {
                    "role": "assistant",
                    "model": "synthetic",
                    "provider": "synthetic",
                    "usage": usage,
                    "durationMs": 900,
                    "stopReason": "toolUse",
                    "content": [{"type": "toolCall", "id": cid, "name": tool, "arguments": args}],
                },
            }
        )
        self.ts += dur
        self.recs.append(
            {
                "type": "message",
                "id": self.rid(),
                "timestamp": self.iso(),
                "message": {
                    "role": "toolResult",
                    "toolCallId": cid,
                    "toolName": tool,
                    "isError": err,
                    "durationMs": dur,
                    "content": [{"type": "text", "text": result}],
                },
            }
        )
        self.labels[self.k] = label

    def user(self):
        self.ts += 1000
        self.recs.append(
            {
                "type": "message",
                "id": self.rid(),
                "timestamp": self.iso(),
                "message": {"role": "user", "content": [{"type": "text", "text": "x"}]},
            }
        )


def synthetic_corpus(seed: int = 7, n: int = 60) -> list[Builder]:
    """Mixed sessions: normal work, identical-call loops of 3-8, benign 2x re-reads, stalls, slow-but-declared calls."""
    rnd = random.Random(seed)
    out = []
    for i in range(n):
        b = Builder(f"syn-{i}")
        b.user()
        for j in range(rnd.randint(5, 12)):
            b.call("bash", {"command": f"step {i}-{j}"}, f"out {i}-{j}", dur=rnd.randint(10, 400))
        kind = rnd.choice(["normal", "loop", "benign_repeat", "stall", "slow_declared", "churn"])
        if kind == "loop":
            for q in range(rnd.randint(3, 8)):
                b.call(
                    "bash",
                    {"command": "poll status"},
                    "still pending",
                    label="loop" if q >= 2 else "fine",
                )
        elif kind == "benign_repeat":
            for _ in range(2):
                b.call("read", {"path": "a.txt"}, "same text")
        elif kind == "stall":
            b.call(
                "bash",
                {"command": "hang"},
                "done",
                dur=rnd.choice([45_000, 90_000, 300_000]),
                label="stall",
            )
        elif kind == "slow_declared":
            b.call(
                "bash", {"command": "run suite", "timeout": 10}, "ok", dur=rnd.randint(2000, 9000)
            )
        elif kind == "churn":
            for q in range(rnd.randint(3, 5)):
                b.call("bash", {"command": "flaky"}, f"boom {q}", err=True)
        b.user()
        for j in range(rnd.randint(1, 4)):
            b.call("bash", {"command": f"after {i}-{j}"}, f"o {i}-{j}", dur=rnd.randint(10, 400))
        out.append(b)
    return out


# ------------------------------------------------------------------ evaluation
def predict(sc: ae.Scorer, sess_key: str, recs: list[dict]) -> dict[int, set[str]]:
    """Replay records through a fresh scorer; return call ordinal -> predicted labels {'loop','stall'}."""
    s = sc.sessions.setdefault(sess_key, ae.Session(sess_key))
    pred: dict[int, set[str]] = {}
    for r in recs:
        for e in sc.feed(s, r):
            if e["kind"] == "call" and e["class"] == "loop":
                pred.setdefault(e["call"], set()).add("loop")
            if e["kind"] == "flag" and e["flag"] in ("stalled_tool", "no_result") and e.get("call"):
                pred.setdefault(e["call"], set()).add("stall")
    return pred


def confusion(items: list[tuple[str, set[str]]]) -> dict:
    """items: (true label, predicted labels) per call."""
    res = {}
    for lab in ("loop", "stall"):
        tp = sum(1 for t, p in items if t == lab and lab in p)
        fp = sum(1 for t, p in items if t != lab and lab in p)
        fn = sum(1 for t, p in items if t == lab and lab not in p)
        res[lab] = {
            "tp": tp,
            "fp": fp,
            "fn": fn,
            "precision": round(tp / (tp + fp), 3) if tp + fp else "n/a",
            "recall": round(tp / (tp + fn), 3) if tp + fn else "n/a",
        }
    return res


def eval_synthetic(thresholds: dict) -> dict:
    items = []
    for b in synthetic_corpus():
        pred = predict(ae.Scorer(thresholds=thresholds), b.sid, b.recs)
        items += [(b.labels[i], pred.get(i, set())) for i in b.labels]
    return {"calls": len(items), **confusion(items)}


def load_real(root: Path) -> dict[str, list[dict]]:
    out = {}
    for p in sorted(root.rglob("*.jsonl")):
        recs = [json.loads(x) for x in p.read_text().splitlines() if x.strip()]
        sid = next((r["id"] for r in recs if r.get("type") == "session"), p.stem)
        out[ae.h(sid)] = recs
    return out


def eval_real(root: Path, labels: dict, thresholds: dict) -> dict:
    items, sessions = [], []
    for sid8, recs in load_real(root).items():
        if sid8 not in labels["sessions"]:
            continue
        pred = predict(ae.Scorer(thresholds=thresholds), sid8, recs)
        lab = labels["sessions"][sid8]
        n_calls = sum(1 for r in recs if (r.get("message") or {}).get("role") == "toolResult")
        for i in range(1, n_calls + 1):
            items.append((lab["calls"].get(str(i), "fine"), pred.get(i, set())))
        sessions.append((lab["session"], set().union(*pred.values()) if pred else set()))
    return {
        "sessions": len(sessions),
        "calls": len(items),
        "session_flagged": sum(1 for _, p in sessions if p),
        "positives_in_labels": sum(1 for t, _ in items if t != "fine"),
        **confusion(items),
    }


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    ap.add_argument("root", type=Path)
    ap.add_argument("--labels", type=Path, required=True, help="hand-labels JSON (not shipped)")
    a = ap.parse_args(argv)
    labels = json.loads(a.labels.read_text())
    chosen = dict(ae.THRESHOLDS)
    report = {
        "chosen": {
            k: chosen[k]
            for k in ("repeat_k", "stall_floor_ms", "stall_multiple", "churn_n", "edit_n")
        },
        "real": eval_real(a.root, labels, chosen),
        "synthetic": eval_synthetic(chosen),
        "sweeps": {},
    }
    for k in (2, 3, 4, 5):
        report["sweeps"][f"repeat_k={k}"] = {
            "real_loop_fp": eval_real(a.root, labels, {"repeat_k": k})["loop"]["fp"],
            "synthetic_loop": eval_synthetic({"repeat_k": k})["loop"],
        }
    for floor, mult in itertools.product((1000, 5000, 30000), (5, 10, 20, 50)):
        th = {"stall_floor_ms": floor, "stall_multiple": mult}
        report["sweeps"][f"stall floor={floor} mult={mult}"] = {
            "real_stall_fp": eval_real(a.root, labels, th)["stall"]["fp"],
            "synthetic_stall": eval_synthetic(th)["stall"],
        }
    print(json.dumps(report, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
