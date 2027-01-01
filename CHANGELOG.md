# Changelog

## Unreleased

Changes merged to main since 0.1.0rc1.

- Central canonicalization uses a generated incremental graph with scoped append
  staging, immutable revision history and separate latest heads (#5).
- The local dashboard is restyled around unified project costs, sessions and
  account availability (#5). The wheel now also ships the third-party
  `UX-BUILDER-LICENSE.txt` for the bundled dashboard styles, alongside both erg
  licenses; the local runtime still has no third-party dependencies.
- Historical date totals, refresh freshness and browser Back/control restoration
  are corrected, and an unfinished custom-date draft survives background report
  loads (#5, #6).
- The central processor writes spool batches directly through keyed Delta
  upserts, skips empty scheduled starts, and checkpoints accepted batches without
  re-listing the spool; the journal cursor needs the documented legacy drain
  before it is enabled (#10, #11, #13).
- Databricks rate catalog refreshes are limited to at most weekly, or earlier
  (24-hour minimum) when an unknown model is first observed (#9).
- `erg collect` reads Pi assistant and compaction usage, Grok session totals and
  Antigravity session activity; unverifiable usage and missing counters stay
  unknown (#20).
- `erg collect --offline` skips network requests and subprocesses, including Git
  enrichment and external archive decoders (#20).
- Fizeau session logs become session rows, with fresh input kept separate from
  cache reads and writes (#25).
- Cached fizeau quota windows are recorded through normal collection; malformed
  or hostile cache content is rejected or clamped (#24, #28).
- Sessions record the observed model, and quota rows record project and model
  (#29).
- `erg accounts import-quota` imports saved, timestamped JSONL quota snapshots
  offline, without advancing the machine's last sync (#29). Saved Orca account
  rate limits are converted into quota event rows, one per window and reset
  grant, without storing account identifiers or amounts (#22).
- Quota upserts no longer fail when a changed row arrives before the projection
  drains, and Orca readings with negative percentages, non-positive windows or
  out-of-range resets are rejected (#29).
- Published list prices are marked in the rate card (#29).
- Public model rates are refreshed (59-entry bundled card), `deepseek-flash` is
  the canonical key with legacy names as aliases, and OpenAI cache-write durations
  are priced (#33).
- `erg placement` is a read-only JSON report of allowance pace, token totals by
  agent and model, recent dispatch outcomes and published list prices;
  `erg placement record` keeps only structured outcome fields (#32).
- A self-hosted server design (ADR-004, TD-002, CONTRACT-006) and its SQLite
  store accept each batch completely or not at all, ignore repeats, give the same
  totals in any arrival order, and keep unknown values unknown (#21).
  `erg hub send --config` delivers usage to the server and
  `erg hub status --database` reports what it holds (#21).
- Self-hosted delivery uses a random, persistent enrollment ID instead of the
  machine ID (which can include a hostname), hashes call and job IDs outside the
  opaque ID forms before sending, keeps only recognized public model names, and
  excludes conversation bodies (#21; see PRIVACY).
- The hub stores calls in a narrow layout; raw calls older than 90 days are
  closed while scorecard totals and review-model names are kept (#23).
- The hub runs a daily closing task guarded by a clock check, lists held-open
  calls, and waits for a closing run to stop at shutdown (#26).
- `erg hub backup`, `erg hub restore` and `erg hub closing on` are added; a
  restore keeps a copy of what it replaces, refuses newer data unless told
  otherwise, and leaves daily closing off (#27).
- Development tools are updated (Playwright, axe, a dev-only lock pin clearing
  audit advisories), and dependency updates are grouped so they no longer stall
  (#19).
- Pull request CI is slimmed to light checks; heavy suites run on release, the
  `ci:full` label, schedule or dispatch, with an evidence gate for local full
  runs (#7).

The self-hosted hub, the central processor and placement are experimental. A
local ledger is not enrolled in hub delivery by default; sending requires an
explicit `erg hub send` configuration. See README and PRIVACY before enrollment.

## 0.1.0rc1 — 2026-10-29

First local-first release candidate:

- Local agent usage ledger, project/work allocation, dated reference costs,
  account/quota metadata and machine-load reporting in an offline dashboard.
- Explicit forward-only session history enrollment, capture/projection health,
  and independent macOS collector/reporter services.
- Installable wheel and source distribution with static UI, hooks, price snapshot
  and both licenses; no third-party local runtime dependencies.
- Consistent capture/privacy/retention documentation and fresh-install CI checks.
- Locked developer tools and automated lint, formatting, type-debt, architecture,
  coverage, security and browser accessibility/behavior gates.
- Reporting preparation reuse, bounded catch-up scheduling, scoped invalidation
  and indexed delivery queries.
- Full macOS/Linux Python 3.8/3.12 runtime and fresh-install validation.

Central delivery/reporting and fleet rollout are experimental. Automatic billing
charges can be unavailable and remain unknown. Source coverage varies; Linux uses
foreground or operator-managed services. See README and PRIVACY before enrollment.

## 0.1.0 (unreleased baseline)

- Dual-licensed MIT OR Apache-2.0.
- Initial Claude Code/Codex, git, machine-metric and Databricks gateway adapters.
