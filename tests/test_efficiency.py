"""Streaming efficiency scorer (erg/efficiency*.py): replay safety, rules, detectors, outcome link, calibration.

Every record here is synthetic. Run: python -m unittest tests.test_efficiency
"""

import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from erg import cli, collect
from erg import efficiency as ae
from erg import efficiency_calibrate as cal
from erg import efficiency_outcomes as oc


def write(path: Path, recs):
    path.write_text("".join(json.dumps(r) + "\n" for r in recs))


def classes(events):
    return [e["class"] for e in events if e["kind"] == "call"]


def run(b):
    sc = ae.Scorer()
    s = sc.sessions.setdefault("k", ae.Session("k"))
    ev = []
    for r in b.recs:
        ev += sc.feed(s, r)
    return sc, s, ev


class Replay(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        b = cal.Builder("s1")
        b.user()
        b.call("bash", {"command": "a"}, "1")
        b.call("bash", {"command": "b"}, "2")
        self.recs = b.recs
        self.f = self.dir / "s1.jsonl"

    def tearDown(self):
        self.tmp.cleanup()

    def test_second_poll_emits_nothing(self):
        write(self.f, self.recs)
        sc = ae.Scorer()
        self.assertTrue(sc.poll(self.dir))
        self.assertEqual(sc.poll(self.dir), [])

    def test_resume_from_state_processes_each_record_once(self):
        write(self.f, self.recs[:4])
        sc = ae.Scorer()
        first = sc.poll(self.dir)
        state = json.loads(json.dumps(sc.state()))
        with open(self.f, "a") as fh:
            for r in self.recs[4:]:
                fh.write(json.dumps(r) + "\n")
        resumed = ae.Scorer(state=state).poll(self.dir)
        once = ae.Scorer().poll(self.dir)
        ids = [e["event_id"] for e in first + resumed if e["kind"] in ("turn", "call")]
        self.assertEqual(len(ids), len(set(ids)))
        self.assertEqual(
            sorted(ids), sorted(e["event_id"] for e in once if e["kind"] in ("turn", "call"))
        )

    def test_partial_last_line_waits_for_newline(self):
        write(self.f, self.recs)
        data = self.f.read_bytes()
        self.f.write_bytes(data[:-15])  # cut inside the last record, no newline
        sc = ae.Scorer()
        n1 = len([e for e in sc.poll(self.dir) if e["kind"] == "call"])
        self.f.write_bytes(data)
        n2 = len([e for e in sc.poll(self.dir) if e["kind"] == "call"])
        self.assertEqual((n1, n2), (1, 1))

    def test_lost_state_and_truncation_do_not_double_count(self):
        write(self.f, self.recs)
        sc = ae.Scorer()
        sc.poll(self.dir)
        calls = sc.summaries()[0]["n_calls"]
        sc.files[str(self.f)]["offset"] = 10**9  # as if the file were rewritten shorter
        sc.poll(self.dir)
        self.assertEqual(sc.summaries()[0]["n_calls"], calls)

    def test_events_hold_no_content(self):
        b = cal.Builder("s2")
        b.user()
        b.call("bash", {"command": "SECRET-COMMAND"}, "SECRET-OUTPUT")
        write(self.f, b.recs)
        blob = json.dumps(ae.Scorer().poll(self.dir)) + json.dumps(ae.Scorer().state())
        self.assertNotIn("SECRET", blob)
        self.assertNotIn(
            "/synthetic/repo", blob.replace('"cwd"', "")
        )  # cwd is kept only in state, for the link step


class Live(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        b = cal.Builder("s1")
        b.user()
        b.call("bash", {"command": "a"}, "1")
        self.b = b
        self.f = self.dir / "s1.jsonl"
        write(self.f, b.recs)

    def tearDown(self):
        self.tmp.cleanup()

    def scores(self, ev):
        return [e for e in ev if e["kind"] == "score"]

    def test_outcome_arriving_later_rescores_an_untouched_session(self):
        sc = ae.Scorer()
        first = self.scores(sc.poll(self.dir))
        self.assertTrue(first[0]["provisional"])
        self.assertEqual(self.scores(sc.poll(self.dir)), [])
        sc.outcomes["s1"] = "merged"
        later = self.scores(sc.poll(self.dir))
        self.assertEqual(len(later), 1)
        self.assertFalse(later[0]["provisional"])
        self.assertEqual(later[0]["gate"], 1.0)
        self.assertNotEqual(first[0]["event_id"], later[0]["event_id"])
        self.assertEqual(self.scores(sc.poll(self.dir)), [])

    def test_non_terminal_outcome_stays_provisional(self):
        sc = ae.Scorer()
        sc.outcomes["s1"] = "open_commits"
        sc2 = self.scores(sc.poll(self.dir))[0]
        self.assertTrue(sc2["provisional"])
        self.assertEqual(sc2["gate"], ae.GATE_OPEN_PRIOR)

    def test_idle_session_with_unanswered_call_is_flagged_by_wall_clock(self):
        b = cal.Builder("s2")
        b.user()
        b.call("bash", {"command": "x"}, "o")
        b.recs.pop()  # the result never arrives
        write(self.dir / "s2.jsonl", b.recs)
        sc = ae.Scorer()
        self.assertNotIn(
            "no_result", [e.get("flag") for e in sc.poll(self.dir)]
        )  # replay: nothing later exists
        ev = sc.poll(self.dir, now_ms=ae._ts(b.iso()) + 1_200_000)
        self.assertIn("no_result", [e.get("flag") for e in ev])
        self.assertEqual(len(self.scores(ev)), 1)
        again = sc.poll(self.dir, now_ms=ae._ts(b.iso()) + 1_300_000)
        self.assertNotIn("no_result", [e.get("flag") for e in again])  # flagged once

    def test_slow_command_in_live_tail_keeps_its_class(self):
        b = cal.Builder("s3")
        b.user()
        b.call("bash", {"command": "run suite"}, "ok", dur=90_000)
        result = b.recs.pop()
        call_ts = ae._ts(b.recs[-1]["timestamp"])
        f = self.dir / "s3.jsonl"
        write(f, b.recs)
        sc = ae.Scorer()
        sc.poll(self.dir)
        ev = sc.poll(self.dir, now_ms=call_ts + 80_000)  # a 90 s command is still running
        self.assertNotIn("no_result", [e.get("flag") for e in ev])
        self.assertEqual(len(sc.sessions[str(f)].d["pending"]), 1)
        with open(f, "a") as fh:
            fh.write(json.dumps(result) + "\n")
        ev = sc.poll(self.dir, now_ms=call_ts + 91_000)
        calls = [e for e in ev if e["kind"] == "call"]
        self.assertEqual([c["class"] for c in calls], ["productive"])
        self.assertNotEqual(calls[0]["target"], ae.h("bash"))  # target hash survived

    def test_bad_lines_get_distinct_ids_and_idless_records_dedupe(self):
        with open(self.f, "a") as fh:
            fh.write("not json\nalso not json\n")
            fh.write(
                json.dumps({"type": "message", "message": {"role": "user", "content": "x"}}) + "\n"
            )
        sc = ae.Scorer()
        ev = sc.poll(self.dir)
        bad = [e["event_id"] for e in ev if e["kind"] == "bad_record"]
        self.assertEqual(len(bad), len(set(bad)), bad)
        self.assertEqual(len(bad), 2)
        sc.files[str(self.f)]["offset"] = 0  # reread everything
        sc.poll(self.dir)
        self.assertEqual(sc.sessions[str(self.f)].d["user_msgs"], 2)


class Rules(unittest.TestCase):
    def test_productive_and_loop(self):
        b = cal.Builder("a")
        for i in range(4):
            b.call("bash", {"command": "poll"}, "same")
        _, _, ev = run(b)
        self.assertEqual(classes(ev), ["productive", "waste", "loop", "loop"])
        self.assertEqual([e["flag"] for e in ev if e["kind"] == "flag"], ["identical_repeat"])

    def test_changed_result_is_not_a_repeat(self):
        b = cal.Builder("a")
        for i in range(4):
            b.call("bash", {"command": "poll"}, f"r{i}")
        self.assertEqual(set(classes(run(b)[2])), {"productive"})

    def test_failure_retry_and_churn(self):
        b = cal.Builder("a")
        for i in range(3):
            b.call("bash", {"command": "x"}, f"e{i}", err=True)
        b.call("bash", {"command": "x"}, "fixed")
        _, _, ev = run(b)
        self.assertEqual(classes(ev), ["waste", "retry", "retry", "retry"])
        self.assertIn("error_churn", [e.get("flag") for e in ev])

    def test_stall_needs_floor_and_multiple(self):
        b = cal.Builder("a")
        for i in range(6):
            b.call("bash", {"command": f"c{i}"}, "o", dur=40)
        b.call("bash", {"command": "slow"}, "o", dur=2800)  # slow but under the floor
        b.call("bash", {"command": "hang"}, "o", dur=60_000)
        flags = [e for e in run(b)[2] if e.get("flag") == "stalled_tool"]
        self.assertEqual(len(flags), 1)
        self.assertEqual(flags[0]["duration_ms"], 60_000)

    def test_no_result_is_flagged_by_a_later_record(self):
        b = cal.Builder("a")
        b.call("bash", {"command": "x"}, "o")
        b.recs.pop()  # drop the result
        b.ts += 120_000
        b.user()
        self.assertIn("no_result", [e.get("flag") for e in run(b)[2]])

    def test_edit_nonconvergence(self):
        b = cal.Builder("a")
        for n in (10, 20, 30, 40):
            b.call("edit", {"path": "f.py", "new": "x" * n}, "ok")
        self.assertIn("edit_nonconvergence", [e.get("flag") for e in run(b)[2]])
        c = cal.Builder("c")
        for n in (40, 30, 20, 10):
            c.call("edit", {"path": "f.py", "new": "x" * n}, "ok")
        self.assertNotIn("edit_nonconvergence", [e.get("flag") for e in run(c)[2]])

    def test_hook_can_override(self):
        b = cal.Builder("a")
        b.call("bash", {"command": "x"}, "o")
        sc = ae.Scorer(hook=lambda f: "waste")
        s = sc.sessions.setdefault("k", ae.Session("k"))
        ev = [e for r in b.recs for e in sc.feed(s, r)]
        self.assertEqual(classes(ev), ["waste"])

    def test_cost_cache_and_score(self):
        b = cal.Builder("a")
        b.user()
        b.call("bash", {"command": "x"}, "o")
        sc, s, _ = run(b)
        sc2 = sc.score_event(s)
        self.assertAlmostEqual(sc2["cache_hit_rate"], 4000 / 4500, places=3)
        self.assertTrue(sc2["provisional"])
        self.assertEqual(sc2["gate"], ae.GATE_OPEN_PRIOR)
        sc.outcomes["a"] = "reverted"
        self.assertEqual(sc.score_event(s)["score"], 0.0)


class Outcome(unittest.TestCase):
    def git(self, *a):
        subprocess.run(["git", "-C", str(self.repo), *a], check=True, capture_output=True)

    def test_merged_branch_and_out_of_scope(self):
        with tempfile.TemporaryDirectory() as t:
            self.repo = Path(t).resolve() / "r"
            self.repo.mkdir()
            self.git("init", "-q", "-b", "main")
            self.git("config", "user.email", "t@example.invalid")
            self.git("config", "user.name", "t")
            self.git("commit", "-q", "--allow-empty", "-m", "base")
            self.git("checkout", "-q", "-b", "feat")
            self.git("commit", "-q", "--allow-empty", "-m", "work")
            self.git("checkout", "-q", "main")
            now = __import__("time").time() * 1000
            out = oc.link_session(str(self.repo), now - 60_000, now, [self.repo])
            self.assertEqual(
                (out["linked"], out["confidence"]), (True, "medium")
            )  # main checkout, shared branch
            self.git("merge", "-q", "--ff-only", "feat")
            wt = Path(t).resolve() / "wt"
            self.git("worktree", "add", "-q", "-b", "side", str(wt))
            (wt / "f.txt").write_text("x")
            self.git("-C", str(wt), "add", "f.txt")
            self.git("-C", str(wt), "commit", "-q", "-m", "more")
            out = oc.link_session(str(wt), now - 60_000, now, [self.repo])
            self.assertEqual((out["confidence"], out["outcome"]), ("high", "open_commits"))
            self.git("merge", "-q", "--ff-only", "side")
            out = oc.link_session(str(wt), now - 60_000, now, [self.repo])
            self.assertEqual(out["outcome"], "merged")
            self.git("revert", "--no-edit", "HEAD")
            out = oc.link_session(str(wt), now - 60_000, now + 120_000, [self.repo])
            self.assertEqual(out["outcome"], "reverted")
            self.assertEqual(
                oc.outcomes_file(
                    {
                        "a": out,
                        "b": {"outcome": "open_commits", "confidence": "high"},
                        "c": {"outcome": "merged", "confidence": "low"},
                    }
                ),
                {"a": "reverted"},
            )
            outside = oc.link_session("/nonexistent/elsewhere", now, now, [self.repo])
            self.assertEqual((outside["confidence"], outside["outcome"]), ("none", "unlinked"))


class FreshBranch(unittest.TestCase):
    def test_fresh_worktree_is_not_credited_with_others_commits(self):
        with tempfile.TemporaryDirectory() as t:
            repo = Path(t).resolve() / "r"
            repo.mkdir()

            def git(*a, cwd=repo):
                subprocess.run(["git", "-C", str(cwd), *a], check=True, capture_output=True)

            git("init", "-q", "-b", "main")
            git("config", "user.email", "t@example.invalid")
            git("config", "user.name", "t")
            git("commit", "-q", "--allow-empty", "-m", "base")
            now = __import__("time").time() * 1000
            git("commit", "-q", "--allow-empty", "-m", "someone else, inside the window")
            wt = Path(t).resolve() / "wt"
            git("worktree", "add", "-q", "-b", "fresh", str(wt))
            out = oc.link_session(str(wt), now - 3_600_000, now + 60_000, [repo])
            self.assertEqual(out["outcome"], "no_commits")
            self.assertEqual(out["commits_in_window"], 0)
            self.assertNotEqual(out["confidence"], "high")


class Calibration(unittest.TestCase):
    def test_chosen_thresholds_on_synthetic_corpus(self):
        r = cal.eval_synthetic(dict(ae.THRESHOLDS))
        self.assertEqual(
            (r["loop"]["fp"], r["loop"]["fn"], r["stall"]["fp"], r["stall"]["fn"]), (0, 0, 0, 0)
        )
        self.assertGreater(r["loop"]["tp"], 0)
        self.assertGreater(
            cal.eval_synthetic({"repeat_k": 2})["loop"]["fp"], 0
        )  # benign 2x re-reads are not loops


FIXTURE = Path(__file__).parent / "fixtures" / "efficiency_equivalence.json"


class AtlasEquivalence(unittest.TestCase):
    """Outputs captured from the Atlas scorer (Atlas main 7dd1c2e8) on synthetic sessions must not drift."""

    @classmethod
    def setUpClass(cls):
        cls.fx = json.loads(FIXTURE.read_text())

    def replay(self, outcomes=None, prices=None):
        with tempfile.TemporaryDirectory() as tmp:
            for sid, recs in self.fx["sessions"].items():
                write(Path(tmp) / f"{sid}.jsonl", recs)
            sc = ae.Scorer(prices=prices)
            sc.outcomes.update(outcomes or {})
            events = sc.poll(Path(tmp))
            return json.loads(json.dumps(events)), json.loads(json.dumps(sc.summaries()))

    def test_replay_events_and_summaries_match(self):
        events, summaries = self.replay()
        self.assertEqual(events, self.fx["replay"]["events"])
        self.assertEqual(summaries, self.fx["replay"]["summaries"])

    def test_outcomes_and_prices_match(self):
        case = self.fx["replay_outcomes_prices"]
        events, summaries = self.replay(case["outcomes"], case["prices"])
        self.assertEqual(events, case["events"])
        self.assertEqual(summaries, case["summaries"])

    def test_calibration_synthetic_matches(self):
        self.assertEqual(cal.eval_synthetic(dict(ae.THRESHOLDS)), self.fx["calibration_synthetic"])


class CliEntry(unittest.TestCase):
    def test_replay_defaults_to_the_pi_roots_erg_discovers(self):
        b = cal.Builder("cli-1")
        b.user()
        b.call("bash", {"command": "a"}, "1")
        with tempfile.TemporaryDirectory() as tmp:
            agent = Path(tmp) / "agent"
            (agent / "sessions").mkdir(parents=True)
            write(agent / "sessions" / "cli-1.jsonl", b.recs)
            out = Path(tmp) / "events.jsonl"
            env = {"PI_CODING_AGENT_DIR": str(agent), "ERG_STATE_DIR": str(Path(tmp) / "state")}
            with patch.dict("os.environ", env), patch.object(collect, "HOME", tmp):
                self.assertEqual(cli.main(["efficiency", "replay", "--out", str(out)]), 0)
            kinds = [json.loads(line)["kind"] for line in out.read_text().splitlines()]
        self.assertEqual(kinds.count("score"), 1)
        self.assertIn("call", kinds)


if __name__ == "__main__":
    unittest.main()
