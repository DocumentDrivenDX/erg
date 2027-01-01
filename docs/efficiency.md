# Pi session efficiency scorer

`erg efficiency` scores Pi coding-agent sessions from their local JSONL logs. It is a
streaming, replay-safe, stdlib-only scorer: each session yields derived events (turns,
calls classified `productive`, `retry`, `waste` or `loop`, and flags such as
`identical_repeat`, `error_churn`, `stalled_tool`, `edit_nonconvergence`, `no_result`)
and a running provisional score. Ported from the Atlas scorer with identical behaviour;
the method and threshold rationale are in the Atlas methods note
(docs/agent-efficiency-scorer.md).

```sh
erg efficiency replay [ROOT] [--out events.jsonl]               # stateless, whole corpus
erg efficiency tail   [ROOT] --state state.json [--out events.jsonl] [--interval SECONDS]
erg efficiency outcomes state.json --allow-root /path/to/repo [--write-outcomes outcomes.json]
erg efficiency calibrate ROOT --labels labels.json              # threshold check against your own labels
```

`ROOT` defaults to the Pi session directories erg already discovers
(`collect.pi_roots()`, including `PI_CODING_AGENT_DIR` and configured
`pi_session_dirs`). `--prices` takes `{model: {input, output, cacheRead, cacheWrite}}`
in USD per million tokens; `--outcomes` takes `{session id: merged|accepted_unmerged|reverted|abandoned}`.
`outcomes` reads only local `git` metadata under the `--allow-root` repositories and
makes no network calls. `calibrate` needs a labels file you author; none is shipped.

Privacy: events and state hold counts, durations, class labels and short hashes of
arguments and results. No prompt, command, path or tool output is copied. The scorer
reads session files in place and does not write to erg's ledger. See
[PRIVACY.md](../PRIVACY.md); tests use synthetic sessions only.

Tests: `tests/test_efficiency.py`; `tests/fixtures/efficiency_equivalence.json` holds
outputs captured from the Atlas scorer on synthetic sessions, so drift from the
original behaviour fails a test.
