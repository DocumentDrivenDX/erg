# Local release and agent scorecard audit

Erg's sole published release is the October 29 prerelease `v0.1.0rc1`
(`6b66620`). Main at `385dc70` still reports that version and is well past
the tag: it adds unified reporting, central processing, the Pi, Grok and
Antigravity session adapters, Fizeau session and quota capture, Orca quota
events, offline JSONL quota import, published rate provenance, local placement
signals and a self-hosted hub store with closing and backup. The published
platform evidence applies to the tagged tree only. See [release evidence](local-first-release.md)
and the [PRD](../01-frame/prd.md).

| Area | Implemented and open |
| --- | --- |
| Local capture and reports | Native Claude, Codex and Pi sessions; Grok (usage as validated `summary_only` totals) and Antigravity (activity times only, token counts unknown) in the packaged collector, not the standalone or SSH collector; plus selected OpenCode and Copilot formats. SQLite, replay-safe usage, opt-in forward history, offline rates, explicit project splits and independent loopback reporting. Linux supports foreground collection/reporting and cron. Managed service installation is macOS-only. |
| Work and host | Verified commit/PR links, explicit task tags, prompt sizes, host counters, lagged correlation and unexplained-load views. Fizeau sessions and quota are read. General GPU/thermal coverage, Fizeau measurement capture and versioned work-unit/energy efficiency remain incomplete. |
| Gateway and central | Gateway reads retain requester and usage, and the Coverage table flags gateway-only days. Reconciliation requires exact shared identity; the legacy gateway fetch puts its ID in the synthetic UID and omits canonical `request_id`. The PRD's token-similarity sketch is obsolete. The self-hosted hub store (raw-call closing, backup and restore) is on main. A ClickHouse hybrid hub store is open pull request #30, not shipped. Private rollout, project master sync and fleet qualification remain open. OTel stays deferred. |
| Release proof | The implementation plan still describes a candidate awaiting publication. Refresh the docs for the current split CI gates, bump the static version and installed-smoke expectation, and qualify the exact stable revision. The scheduled Heavy workflow failed weekly on macOS from 2026-12-14 because of a test temp-path bug with symlinked temporary directories (fixed by #34); #31 was red on macOS for the same bug. Heavy must show green on main before qualification. The ADR-004 hub release gate is open. Kill tests cover a crash around commit and during closing, and restore tests exist, but the gate still lacks kills during a checkpoint and during a backup, the restore, resync and Dispatcher resend scenario, and a recorded 30-minute load run at 100 calls a second (`scripts/measure-hub-load.py` exists; no run is recorded). PRD targets of 2% reconciliation, 90% price coverage and 10× representative catch-up capacity lack current release evidence. |

## Dependencies

The development-tool update (#19) merged on 2026-12-12 and unblocked
dependency updates. It refreshed the `filelock` development pin and groups the
browser tools under npm Dependabot updates with the existing labels plus
`ci:full`; the workflow uses that label to require a successful heavy run. The
earlier axe and Playwright pull requests #15 and #18 were closed unmerged.
The workflow-only updates #16 (`setup-uv` 10.3.3 → 10.4.2) and #17
(`setup-node` 7.1.0 → 7.2.0) merged on 2026-12-25. Still open: the Playwright
bump #31 (1.65.2 → 1.66.1) in the browser-tools group, red on macOS until #34.

## Scorecard inputs

| Agent | Evidence available |
| --- | --- |
| Claude Code | Model, session and parent, prompt size, edit evidence, timestamps and native input/cache/output counts. Dated API-equivalent value and available native session estimates have separate provenance. |
| Codex | Session/model/provider, prompt sizes, edits and timestamps. Native per-response usage or a counter fallback with cache and reasoning subsets. API reference value and available account or billing evidence remain separate. |
| Pi with local Qwen4 | Pi JSONL supplies model/provider, timestamps and observed usage when emitted. Reported cost is an estimate. No qualifying Qwen4 fixture or exact packaged rate. |
| Grok | Native metadata-only session adapter (reads local Grok CLI sessions). Usage depends on what the sessions record; no qualifying fixture yet. A Grok model can also appear under a supported harness if it emits usable usage. |

Use metadata-only dispatch and review records keyed by job, attempt and native
session for jobs assigned, finished, first-pass review and rework. Derive job
elapsed time from dispatch and completion and reuse canonical calls for token
totals, with coverage for missing links and usage. Session timestamps give
observed bounds. Keep reference value, billed amounts and subscription
allocation distinct. Local cash cost requires measured energy and a tariff.

Next steps are independent review and current platform qualification for a
stable local release, then an exact-ID gateway fixture, a dispatch/review
contract and fixture, and fixture qualification of Grok and Qwen4 before
joining usage and costs by job. Decide release timing and scorecard definitions
with the owner. Use fixture-only data until the owner approves live inputs.
