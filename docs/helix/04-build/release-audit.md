# Local release and agent scorecard audit

Erg's sole published release is the October 29 prerelease `v0.1.0rc1`
(`6b66620`). Main at `2f88b6e` still reports that version and adds unified
reporting and central processing changes. The published platform evidence
applies to the tagged tree. See [release evidence](local-first-release.md)
and the [PRD](../01-frame/prd.md).

| Area | Implemented and open |
| --- | --- |
| Local capture and reports | Native Claude, Codex and Pi, plus selected OpenCode and Copilot formats. SQLite, replay-safe usage, opt-in forward history, offline rates, explicit project splits and independent loopback reporting. Linux supports foreground collection/reporting and cron. Managed service installation is macOS-only. |
| Work and host | Verified commit/PR links, explicit task tags, prompt sizes, host counters, lagged correlation and unexplained-load views. General GPU/thermal coverage, Fizeau measurement capture and versioned work-unit/energy efficiency remain incomplete. |
| Gateway and central | Gateway reads retain requester and usage, and the Coverage table flags gateway-only days. Reconciliation requires exact shared identity; the legacy gateway fetch puts its ID in the synthetic UID and omits canonical `request_id`. The PRD's token-similarity sketch is obsolete. Private rollout, project master sync and fleet qualification remain open. OTel stays deferred. |
| Release proof | The implementation plan still describes a candidate awaiting publication. Refresh the docs for the current split CI gates, bump the static version and installed-smoke expectation, and qualify the exact stable revision. PRD targets of 2% reconciliation, 90% price coverage, first report under five minutes and 10× representative catch-up capacity lack current release evidence. |

## Dependencies

PRs #15 and #18 update axe and Playwright and failed the hosted evidence gate.
Workflow-only #16 and #17 passed their individual required checks and are
outside this change. The combined npm update passed all 44 browser tests.
The first full local check passed 791 checked tests with eight permitted
skips, then stopped at the audit of the existing `filelock` development pin.
The follow-up refreshes that pin and groups the browser tools under npm
Dependabot updates with the existing labels plus `ci:full`. The current
workflow uses that label to require a successful heavy run.

## Scorecard inputs

| Agent | Evidence available |
| --- | --- |
| Claude Code | Model, session and parent, prompt size, edit evidence, timestamps and native input/cache/output counts. Dated API-equivalent value and available native session estimates have separate provenance. |
| Codex | Session/model/provider, prompt sizes, edits and timestamps. Native per-response usage or a counter fallback with cache and reasoning subsets. API reference value and available account or billing evidence remain separate. |
| Pi with local Qwen4 | Pi JSONL supplies model/provider, timestamps and observed usage when emitted. Reported cost is an estimate. No qualifying Qwen4 fixture or exact packaged rate. |
| Grok | No native session adapter. A Grok model can appear under a supported harness if the harness emits usable usage. |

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
