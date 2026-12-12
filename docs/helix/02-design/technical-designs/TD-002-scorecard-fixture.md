---
ddx:
  id: TD-002.fixture
  status: proposed
  authoring:
    home: repo
  links: [TD-002]
---
# Golden fixture: scorecard v1

This fixes the scorecard rules in [TD-002 section 4](TD-002-self-hosted-server.md) before
any code exists. All data is invented. Copy the JSON below unchanged to
`tests/fixtures/hub_scorecard_v1.json`. If code and fixture disagree, the code is wrong
unless the TD changes first.

## How to read it

- `price_card` is a file for `ERG_PRICE_LEDGER`, in dollars per million tokens.
- A `sessions` row is `[machine, tool, session, kind, parent_session]`. Load it with
  `uid = tool:session`, `ts` and `last_ts` 1796083200, and `usage_status` `observed`.
- A `calls` row is `[machine, tool, uid, ts, session, model, fresh_in, cache_read,
  cache_write, out, cache_write_5m, cache_write_1h]`. Load it with `kind` `main` and
  `reasoning` 0.
- `work` is in arrival order. Apply the Dispatcher opaque ID transform to
  `job_id` in each job and review before submitting it.
- The two periods are 1 and 2 December 2026, UTC.

```json
{
 "price_card": {"entries": [
  {"model": "fixture-a", "as_of": "2026-01-01", "source": "fixture", "input": 1, "cache_read": 0.1, "cache_write_5m": 2, "cache_write_1h": 4, "output": 10, "tiers": []},
  {"model": "fixture-b", "as_of": "2026-01-01", "source": "fixture", "input": 2, "cache_read": 0.2, "output": 20, "tiers": []}]},
 "sessions": [
  ["A", "claude", "00000000-0000-4000-8000-000000000001", "main", ""],
  ["A", "claude", "a0000000000000001", "subagent", "00000000-0000-4000-8000-000000000001"],
  ["A", "claude", "00000000-0000-4000-8000-000000000002", "main", ""],
  ["B", "claude", "00000000-0000-4000-8000-000000000002", "main", ""],
  ["A", "claude", "00000000-0000-4000-8000-000000000003", "main", ""],
  ["B", "codex", "00000000-0000-4000-8000-000000000005", "main", ""],
  ["B", "codex", "00000000-0000-4000-8000-000000000009", "main", ""]],
 "calls": [
  ["A", "claude", "c:msg_1", 1796086800, "00000000-0000-4000-8000-000000000001", "fixture-a", 1000000, 0, 0, 100000, null, null],
  ["A", "claude", "c:msg_2", 1796086900, "00000000-0000-4000-8000-000000000001", "fixture-a", 0, 1000000, 100000, 0, null, null],
  ["A", "claude", "c:msg_3", 1796087000, "a0000000000000001", "fixture-b", 500000, 0, 0, 50000, null, null],
  ["A", "claude", "c:msg_4", 1796169000, "00000000-0000-4000-8000-000000000002", "fixture-a", 200000, 0, 100000, 20000, 100000, 0],
  ["A", "claude", "c:msg_5", 1796169660, "00000000-0000-4000-8000-000000000002", "fixture-a", 300000, 0, 0, 30000, null, null],
  ["B", "claude", "c:msg_5", 1796169660, "00000000-0000-4000-8000-000000000002", "fixture-a", 300000, 0, 0, 30000, null, null],
  ["A", "claude", "c:msg_6", 1796170599, "00000000-0000-4000-8000-000000000003", "fixture-a", 10000, 0, 0, 1000, null, null],
  ["A", "claude", "c:msg_7", 1796170600, "00000000-0000-4000-8000-000000000003", "fixture-a", 20000, 0, 0, 2000, null, null],
  ["A", "claude", "c:msg_8", 1796171600, "00000000-0000-4000-8000-000000000003", "fixture-a", 40000, 0, 0, 4000, null, null],
  ["B", "codex", "x:resp_1", 1796090000, "00000000-0000-4000-8000-000000000005", "fixture-b", 100000, 0, 0, 10000, null, null],
  ["B", "codex", "x:resp_2", 1796090100, "00000000-0000-4000-8000-000000000005", "fixture-unpriced", 700000, 0, 0, 70000, null, null],
  ["B", "codex", "x:resp_3", 1796090200, "00000000-0000-4000-8000-000000000009", "fixture-b", 900000, 0, 0, 90000, null, null]],
 "work": [
  {"type": "review", "job_id": "j1", "round": 1, "revision": 1, "verdict": "pass", "reviewed_at": 1796091000},
  {"type": "job", "job_id": "j1", "revision": 1, "agent": "claude", "model": "fixture-a", "started_at": 1796086800, "finished_at": null, "outcome": "open", "sessions": []},
  {"type": "job", "job_id": "j1", "revision": 2, "agent": "claude", "model": "fixture-a", "started_at": 1796086800, "finished_at": 1796090400, "outcome": "finished", "sessions": [{"tool": "claude", "session": "00000000-0000-4000-8000-000000000001"}]},
  {"type": "job", "job_id": "j2", "revision": 1, "agent": "claude", "model": "fixture-a", "started_at": 1796169000, "finished_at": 1796170200, "outcome": "finished", "sessions": [{"tool": "claude", "session": "00000000-0000-4000-8000-000000000002"}]},
  {"type": "review", "job_id": "j2", "round": 1, "revision": 1, "verdict": "changes", "reviewed_at": 1796170300},
  {"type": "review", "job_id": "j2", "round": 2, "revision": 1, "verdict": "pass", "reviewed_at": 1796170400},
  {"type": "job", "job_id": "j3", "revision": 1, "agent": "claude", "model": "fixture-a", "started_at": 1796169600, "finished_at": 1796170600, "outcome": "finished", "sessions": [{"tool": "claude", "session": "00000000-0000-4000-8000-000000000003"}]},
  {"type": "job", "job_id": "j4", "revision": 1, "agent": "claude", "model": "fixture-a", "started_at": 1796170600, "finished_at": 1796171600, "outcome": "finished", "sessions": [{"tool": "claude", "session": "00000000-0000-4000-8000-000000000003"}]},
  {"type": "job", "job_id": "j5", "revision": 1, "agent": "codex", "model": "fixture-b", "started_at": 1796090000, "finished_at": 1796090300, "outcome": "finished", "sessions": [{"tool": "codex", "session": "00000000-0000-4000-8000-000000000005"}]},
  {"type": "job", "job_id": "j6", "revision": 1, "agent": "codex", "model": "fixture-b", "started_at": 1796083200, "finished_at": 1796083300, "outcome": "failed", "sessions": []},
  {"type": "job", "job_id": "j7", "revision": 1, "agent": "codex", "model": "fixture-b", "started_at": 1796180000, "finished_at": null, "outcome": "open", "sessions": [{"tool": "codex", "session": "00000000-0000-4000-8000-000000000007"}]},
  {"type": "review", "job_id": "j7", "round": 2, "revision": 1, "verdict": "changes", "reviewed_at": 1796181000}],
 "expected": [
  {"from": 1796083200, "to": 1796169600, "ambiguous_calls": 0, "rows": [
   {"agent": "claude", "model": "fixture-a", "jobs": 2, "finished": 2, "first_reviewed": 2, "passed_first": 1, "rework_jobs": 1, "rework_rounds": 1, "seconds": 4800, "jobs_without_usage": 0, "calls": 5, "fresh_in": 2000000, "cache_read": 1000000, "cache_write": 200000, "out": 200000, "other_model_calls": 0, "other_model_jobs": 0, "unknown_token_calls": 0, "unpriced_calls": 0, "known_cost_low_usd": 5.5, "known_cost_high_usd": 5.7, "cost_low_usd": 5.5, "cost_high_usd": 5.7},
   {"agent": "codex", "model": "fixture-b", "jobs": 2, "finished": 1, "first_reviewed": 0, "passed_first": 0, "rework_jobs": 0, "rework_rounds": 0, "seconds": 300, "jobs_without_usage": 1, "calls": 2, "fresh_in": 800000, "cache_read": 0, "cache_write": 0, "out": 80000, "other_model_calls": 0, "other_model_jobs": 0, "unknown_token_calls": 0, "unpriced_calls": 1, "known_cost_low_usd": 0.4, "known_cost_high_usd": 0.4, "cost_low_usd": null, "cost_high_usd": null}]},
  {"from": 1796169600, "to": 1796256000, "ambiguous_calls": 1, "rows": [
   {"agent": "claude", "model": "fixture-a", "jobs": 2, "finished": 2, "first_reviewed": 0, "passed_first": 0, "rework_jobs": 0, "rework_rounds": 0, "seconds": 2000, "jobs_without_usage": 0, "calls": 2, "fresh_in": 30000, "cache_read": 0, "cache_write": 0, "out": 3000, "other_model_calls": 0, "other_model_jobs": 0, "unknown_token_calls": 0, "unpriced_calls": 0, "known_cost_low_usd": 0.06, "known_cost_high_usd": 0.06, "cost_low_usd": 0.06, "cost_high_usd": 0.06},
   {"agent": "codex", "model": "fixture-b", "jobs": 1, "finished": 0, "first_reviewed": 0, "passed_first": 0, "rework_jobs": 1, "rework_rounds": 1, "seconds": 0, "jobs_without_usage": 1, "calls": 0, "fresh_in": null, "cache_read": null, "cache_write": null, "out": null, "other_model_calls": 0, "other_model_jobs": 0, "unknown_token_calls": 0, "unpriced_calls": 0, "known_cost_low_usd": null, "known_cost_high_usd": null, "cost_low_usd": null, "cost_high_usd": null}]}]
}
```

## What each case proves

| Case | Rule | Result |
|---|---|---|
| `j1` review arrives first; `j1` has two revisions | 3, 4 | One job, one review |
| `msg_3`, a subagent on another model | 6 | Counts in `j1`'s `fixture-a` row |
| `msg_2`, cache-write split unknown | price range | $0.30 to $0.50 |
| `j2` starts before midnight and ends after | 5 | Job, reviews and `msg_5` all in period 1 |
| `msg_5` on machines A and B | one call | Counted once |
| `j2`: changes, then pass | 3 | Not passed first; one rework round |
| `j3` starts exactly at midnight | 1 | Period 2 only |
| `j3` and `j4` share a session; `msg_7` falls on the boundary | 1, 6 | `msg_6` to `j3`, `msg_7` to `j4` |
| `msg_8` at `j4`'s end | 1, 6 | Ambiguous; in no row |
| `resp_2` has no price | 7 | Tokens counted; complete cost null |
| `resp_3`, session listed by no job | 6 | In no row and not ambiguous |
| `j6` lists no session | 7 | `jobs_without_usage` |
| `j7` is open with only a round-2 review | 3, 7 | Not first-reviewed; one rework; tokens null |

Worked cost for period 1, `claude`: `msg_1` 2.00, `msg_2` 0.30 to 0.50, `msg_3` 2.00,
`msg_4` 0.60 and `msg_5` 0.60, giving 5.50 to 5.70.

The expected numbers were worked by hand and matched by a throwaway query using the current
`store.ingest`, `session_usage.calls` and `rates` code.

## Checks to run on it

1. Each `expected` entry matches exactly; dollars are rounded to six places.
2. Loading all calls twice and posting `work` twice changes nothing.
3. Posting `work` in reverse order gives the same result.
4. A third period, `[1796256000, 1796342400)`, returns no rows and zero ambiguous calls.
5. After settling and deletion run with the clock at 1804809600 (101 days after 1 December),
   both results are unchanged and only calls in session `…0007`, listed by the open job,
   would be kept. There are none, so the call table is empty.

Checks 1 to 4 belong to slice 1d and check 5 to slice 3.
