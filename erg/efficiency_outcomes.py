"""Best-effort join of a scored session to a git repository, branch and outcome, from local checkouts only.

    erg efficiency outcomes EVENTS_OR_STATE.json --allow-root /path/to/repo [--allow-root ...]

Inputs are each session's `cwd` and time window (from the scorer's state file). Reads only: `git worktree list`,
`git log`, `git merge-base`, `git for-each-ref`, run with `-C <allowed root>`. It never enters a session's own directory
unless that directory is itself inside an allowed root, makes no network call and uses no forge API.

The join is a chain of guesses; each link reports a confidence:
  high    cwd is a linked worktree of an allowed repository, on its own non-default branch, with commits in the window
  medium  cwd is a worktree or the main checkout but the branch is shared (default branch) or has no commits in window
  low     cwd is inside an allowed repository only by path prefix (a subdirectory) or the worktree list is ambiguous
  none    cwd is outside every allowed root, or not a git repository: nothing is read

Outcome states: merged, reverted, open_commits (commits in window, not on the default branch), no_commits (linked,
nothing committed in the window), unlinked. `accepted_unmerged` and `abandoned` are not derivable from git alone.
"""

from __future__ import annotations

import argparse
import json
import subprocess
from pathlib import Path

UNOBTAINABLE = [
    "pull request number and state for squash or rebase merges (the branch tip is not an ancestor of the default branch; "
    "only a deleted upstream, '[gone]', hints at it) - needs the forge",
    "test and CI results - needs the forge or the runner",
    "human accept without merge, human takeover, restart of the same task in a new session",
    "any session whose cwd is outside the allowed roots, or whose worktree has since been removed",
    "revert detection beyond 'This reverts commit <sha>' in the default branch's local history",
]


def _git(root: Path, *args: str, timeout: int = 20) -> str | None:
    try:
        r = subprocess.run(
            ["git", "-C", str(root), *args], capture_output=True, text=True, timeout=timeout
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return r.stdout if r.returncode == 0 else None


def worktrees(root: Path) -> list[dict]:
    out = _git(root, "worktree", "list", "--porcelain")
    items, cur = [], {}
    for line in (out or "").splitlines() + [""]:
        if not line:
            if cur:
                items.append(cur)
            cur = {}
            continue
        k, _, v = line.partition(" ")
        cur[k] = v
    return items


def default_branch(root: Path) -> str | None:
    head = _git(root, "symbolic-ref", "--short", "refs/remotes/origin/HEAD")
    if head:
        return head.strip()
    for cand in ("origin/main", "origin/master", "main", "master"):
        if _git(root, "rev-parse", "--verify", "--quiet", cand):
            return cand
    return None


def link_session(
    cwd: str | None, start_ms: float | None, end_ms: float | None, allow_roots: list[Path]
) -> dict:
    res = {
        "linked": False,
        "confidence": "none",
        "repo": None,
        "branch": None,
        "outcome": "unlinked",
        "commits_in_window": None,
        "pr": "unavailable_locally",
        "notes": [],
    }
    if not cwd:
        res["notes"].append("no cwd")
        return res
    cwd_p = Path(cwd)
    root = next((r for r in allow_roots if cwd_p == r or r in cwd_p.parents), None)
    if root is None:
        # the cwd may be a linked worktree of an allowed repository; the repository's own worktree list says so
        for r in allow_roots:
            if any(Path(w.get("worktree", "")) == cwd_p for w in worktrees(r)):
                root = r
                break
    if root is None:
        res["notes"].append("cwd outside allowed roots")
        return res
    res["repo"] = root.name
    wts = worktrees(root)
    match = next((w for w in wts if Path(w.get("worktree", "")) == cwd_p), None)
    if match is None:
        res.update(linked=True, confidence="low")
        res["notes"].append("cwd is a subdirectory or unlisted worktree; branch unknown")
        match = next((w for w in wts if Path(w.get("worktree", "")) == root), None)
    branch = (match or {}).get("branch", "")
    if branch.startswith("refs/heads/"):
        branch = branch[len("refs/heads/") :]
    branch = branch or None
    dflt = default_branch(root)
    if branch is None:
        res.update(linked=True, confidence="low")
        res["notes"].append("detached HEAD or no branch")
        return res
    res.update(linked=True, branch=branch)
    short_default = dflt or ""
    if short_default.startswith("origin/"):
        short_default = short_default[len("origin/") :]
    since = f"@{int(start_ms / 1000)}" if start_ms else None
    until = (
        f"@{int(end_ms / 1000) + 3600}" if end_ms else None
    )  # an hour's grace: commits follow the last tool call
    window = [f"--since={since}"] if since else []
    window += [f"--until={until}"] if until else []
    shared = branch == short_default
    if shared or not dflt:
        shas = (_git(root, "log", branch, "--format=%H", *window, "-n", "200") or "").split()
    else:
        # only commits the branch made itself: those after its creation point (first reflog entry), else ahead of default.
        # Counting the whole history would credit the branch with other people's commits to the default branch.
        log = (_git(root, "reflog", "show", "--format=%H", f"refs/heads/{branch}") or "").split()
        rng = f"{log[-1]}..{branch}" if log else f"{dflt}..{branch}"
        shas = (_git(root, "log", rng, "--format=%H", *window, "-n", "200") or "").split()
    res["commits_in_window"] = len(shas)
    if res["confidence"] != "low":
        res["confidence"] = "high" if (not shared and shas) else "medium"
    if not shas:
        res["outcome"] = "no_commits"
        return res
    if dflt and not shared:
        ahead = (_git(root, "rev-list", "--count", f"{dflt}..{branch}") or "").strip()
        if ahead == "0":
            res["outcome"] = "merged"
        else:
            res["outcome"] = "open_commits"
            track = (
                _git(root, "for-each-ref", "--format=%(upstream:track)", f"refs/heads/{branch}")
                or ""
            ).strip()
            if track == "[gone]":
                res["notes"].append(
                    "upstream deleted: likely squash or rebase merged; merge state not provable locally"
                )
    elif shared:
        res["outcome"] = "merged"  # committed straight onto the default branch
        res["notes"].append(
            "committed on the default branch; cannot tell a merge from a direct commit"
        )
    if dflt:
        for sha in shas[:50]:
            if (
                _git(
                    root,
                    "log",
                    dflt,
                    "--grep",
                    f"This reverts commit {sha}",
                    "--format=%H",
                    "-n",
                    "1",
                    timeout=30,
                )
                or ""
            ).strip():
                res["outcome"] = "reverted"
                break
    return res


def outcomes_file(links: dict[str, dict]) -> dict[str, str]:
    """Linker output -> the scorer's `--outcomes` file: only `merged` and `reverted`, and only for links above `low`
    confidence. Everything else stays open, because git alone cannot show accepted-unmerged or abandoned."""
    return {
        sid: v["outcome"]
        for sid, v in links.items()
        if v["outcome"] in ("merged", "reverted") and v["confidence"] in ("high", "medium")
    }


def link_all(state: dict, allow_roots: list[Path]) -> tuple[dict[str, dict], dict]:
    links = {}
    for key, s in state.get("sessions", {}).items():
        sid = s.get("id") or key
        links[sid] = link_session(s.get("cwd"), s.get("first_ts"), s.get("last_ts"), allow_roots)
    n = len(links)
    cov = {
        "sessions": n,
        "linked": sum(1 for v in links.values() if v["linked"]),
        "by_confidence": {
            c: sum(1 for v in links.values() if v["confidence"] == c)
            for c in ("high", "medium", "low", "none")
        },
        "by_outcome": {},
        "unobtainable": UNOBTAINABLE,
    }
    for v in links.values():
        cov["by_outcome"][v["outcome"]] = cov["by_outcome"].get(v["outcome"], 0) + 1
    return links, cov


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    ap.add_argument("state", type=Path, help="scorer state file (from `tail --state`)")
    ap.add_argument(
        "--write-outcomes",
        type=Path,
        help="write the scorer's --outcomes file (merged and reverted only)",
    )
    ap.add_argument(
        "--allow-root",
        type=Path,
        action="append",
        default=[],
        help="a repository this tool may read",
    )
    a = ap.parse_args(argv)
    links, cov = link_all(json.loads(a.state.read_text()), [p.resolve() for p in a.allow_root])
    if a.write_outcomes:
        a.write_outcomes.write_text(json.dumps(outcomes_file(links), indent=1, sort_keys=True))
    print(json.dumps({"coverage": cov, "links": links}, indent=1, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
