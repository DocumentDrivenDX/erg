---
ddx:
  id: alignment-2026-12-24
  authoring:
    home: repo
  links: [prd, architecture, ADR-003-local-quality-contract, ADR-004-self-hosted-store, implementation-plan]
kind: improvement-backlog
---

# Alignment review and work queue, 2026-12-24

Scope: the whole repository at main `385dc70`. Desired state is `docs/helix/`
(vision, PRD, FEAT-001/002, user stories, journeys, concerns, architecture,
ADR-001..004, CONTRACT-001..006, TD-001/002, UF-002, and the build plans).
Implementation is `erg/`, `central/`, `tests/`, `e2e/`, CI workflows, the tag
`v0.1.0rc1`, and open pull requests and branches.

## Summary

1. The code is well ahead of the specs. Most PRD requirements have
   implementation and tests, and every FEAT-002 story criterion has an
   implementation and a partly asserting e2e test, but no story criterion is
   fully asserted (see #40). The gaps are mostly in the documents.
2. CI is broken on one axis. The weekly Heavy workflow has failed on macOS since
   2026-12-14 because of a test temp-path bug. The fix is a test-only, one-line
   change.
3. The design and build documents lag the code:
   - the architecture module map names 20 of 75 modules;
   - the implementation plan and release audit predate PRs #20 to #33;
   - CHANGELOG stops at rc1;
   - the README has no `erg hub` section.
4. Some code has no governing requirement: the self-hosted hub (one duplicate
   FR-28 line), local placement and the Fizeau session archive. FR-29 covers the
   quota data that the Orca limits, Fizeau quota and quota-import code records,
   but not the import commands.
5. A few specified behaviours have no test: FR-8/9 host metrics, FR-10
   unexplained load, FR-19 lag, FR-20 sample size. The ADR-004 release gate
   (kill/restore tests, `hub_access`) is unbuilt, as TD-002 §9 already says.

## In flight (do not collide)

| Work | Touches | State |
|---|---|---|
| PR #30, ClickHouse hybrid store for the hub | ADR-004, TD-002, ADR-005 (new), `docs/adr-004-revisit.md`, `docs/clickhouse-hub-build-plan.md`, `implementation-plan.md`, `erg/hub_*` (including `hub_service.py`), about a dozen `tests/test_hub_*` files (including `test_hub_service.py`), `scripts/measure-hub-load.py` (+1054 lines), `erg/cli.py`, `erg/store.py`, `scripts/quality_rules.py`, `quality/tests/test_quality.py`, `.ci/evidence/full-suite.json` | Open, last updated 2026-12-15 |
| PR #31, Playwright bump | `package.json`, `package-lock.json` | Open, red on macOS for the same test bug |
| PRs #16 and #17, setup-uv and setup-node bumps | `.github/workflows/*.yml` | Open, green, 16 days old |
| `dispatcher/local-placement`, `easel/cut3-price-sync`, older `codex/*` branches | none | Already squash-merged or abandoned |

Until #30 lands or is closed, make no structural edits to ADR-004, TD-002, the
self-hosted section of the implementation plan, `erg/hub_*` code, the hub tests,
the hub code in `erg/cli.py` or `scripts/quality_rules.py`. A one-line reference
fix that merges cleanly with #30 is acceptable; #39 makes one such edit in ADR-004.
Queue item 1 (#34) edits the hub test fixture that #30 also changes.

## Findings

Classes: INCOMPLETE (spec ahead of code), STALE (doc behind code), DIVERGENT,
UNDERSPECIFIED (code without governing spec), UNTESTED, BROKEN,
ASSERTED_UNBACKED.

### Broken or stale in CI and pins

| ID | Class | Finding | Evidence |
|---|---|---|---|
| A1 | BROKEN | The Heavy `runtime (macos-latest, 3.12)` job fails. In `test_hub_service.test_backup_skips_when_disk_is_short_and_cleans_up_on_error`, the fixture's `/var/folders` path does not compare equal to the `/private/var` path that `hub_service.backup` resolves. | Runs 49405270874 and 50803761884. `tests/test_hub_store.py` `setup_hub`, `erg/hub_service.py:358-362`. Reproduces with `TMPDIR=/tmp/`. |
| A2 | STALE | The 2026-12-07 Heavy failure was a `pip-audit` advisory that later cleared, and the 2026-11-30 macOS 3.8 job was cancelled for runner capacity. Neither is a code defect. | Runs 47870495816 and 46464935846 |
| A3 | DIVERGENT (minor) | The Heavy matrix uses fail-fast, so a 3.12 failure also cancels the macOS 3.8 job and hides its result. | `.github/workflows/heavy.yml` `runtime` |
| A4 | DIVERGENT (minor) | Node 22 is pinned only in the workflows. There is no `engines` field or `.nvmrc`. | `package.json` |
| A5 | STALE | Dependabot covers actions and npm but not uv, so `uv.lock` and `central/ldp/uv.lock` get no automated bumps. | `.github/dependabot.yml` |
| A6 | DIVERGENT (doc) | ADR-003 and AGENTS.md call `make quality` the gate. PRs actually run lint and test plus an evidence gate, and the full suite runs in Heavy. Only the `ci.yml` header documents these tiers. | ADR-003 line 97, `ci.yml:1-14` |
| A7 | ALIGNED | Actions are SHA-pinned, Python 3.12 matches `.python-version`, and `uv sync --locked` works. The local `quality.py test` result: 1036 tests OK, 6 skipped, 82% line coverage. | Local run, 2026-12-24 |

### Specs behind code (STALE or UNDERSPECIFIED)

| ID | Class | Finding | Evidence |
|---|---|---|---|
| S1 | STALE | The architecture module map omits 55 of 75 `erg/*.py` modules, including all `hub_*` and `work_*` modules, every `history_*` module except `history.py`, and most `project_*` and `report_*` modules. | `docs/helix/02-design/architecture.md` |
| S2 | STALE_PLAN | The implementation plan's self-hosted slices 1 and 3 show as future work, but they shipped in #21, #23, #26 and #27. | `docs/helix/04-build/implementation-plan.md` |
| S3 | STALE | The release audit's head SHA, dependency PR status, merged features and Grok row are all out of date. | `docs/helix/04-build/release-audit.md` |
| S4 | STALE | CHANGELOG has no entry since 2026-10-29, although 134 commits have landed since `v0.1.0rc1`. | `CHANGELOG.md` |
| S5 | STALE | The README does not document `erg hub` (send, status, backup, restore, closing on). | `README.md`, `erg/cli.py` |
| S6 | STALE | The PRD uses FR-28 twice: account discovery, and the self-hosted hub. | `prd.md:146`, `prd.md:184` |
| S7 | STALE | FR-21 (OTel trace export) and FR-22 carry no deferred marker, although concerns.md and AGENTS.md defer OTel. The FR-22 open question is answered by CONTRACT-006 and the delivery code. | `prd.md:188-189`, `prd.md:245-246` |
| S8 | DIVERGENT | The FR-6 acceptance sketch says equal tokens within 2 minutes mark a duplicate. The code deduplicates only on shared request identity, and a test asserts the opposite of the sketch. | `prd.md` FR-6, `erg/store.py:276`, `tests/test_core.py:69` |
| S9 | STALE | Two technical designs share the number TD-002. The fixture TD is still "proposed" although its tests pass. CONTRACT-004 and CONTRACT-005 are "draft" although they are implemented. | `technical-designs/`, `tests/test_hub_fixture.py`, `tests/test_project_rollups.py` |
| S10 | UNDERSPECIFIED | No FR or FEAT governs local placement or the Fizeau session archive. FR-29 covers the quota data recorded by `orca_limits`, `fizeau_quota`, `fizeau_caches` and `quota_import`, but not the import commands. Only the 1,189-line README describes these features. | `erg/placement.py`, `erg/fizeau_sessions.py`, `prd.md` FR-29 |
| S11 | UNDERSPECIFIED | The dashboard layering, with `unified.js` patching the legacy `index.html`, has no design note. | `erg/static/unified.js` |
| S12 | ASSERTED_UNBACKED | The `@covers` tags claimed more than the e2e tests assert. No US-001..003 criterion is fully asserted, and US-001-AC3, US-002-AC3 and US-002-AC4 have no asserting test. `UF-002/implementation.md` repeats the claim. | `user-stories/US-00*.md`, `e2e/unified.spec.js`; #40 |

### Code behind specs (INCOMPLETE)

| ID | Class | Finding | Evidence |
|---|---|---|---|
| C1 | INCOMPLETE | TD-002 §7 `erg/hub_access.py` (tokens, revocation, generations, resync) is not built, as TD-002 §9 says. | No `erg/hub_access.py` |
| C2 | INCOMPLETE | The ADR-004 release gate is incomplete: kill-at-commit and restore tests are missing, and no recorded 100 calls/s run exists. The ADR's throughput numbers have no artifact (ASSERTED_UNBACKED). #30 rewrites `measure-hub-load.py`, so the throughput artifact may arrive there. | `scripts/measure-hub-load.py`, ADR-004 |
| C3 | INCOMPLETE | FR-12 wants a versioned work-unit definition artifact, but the definition is hard-coded. | `erg/work.py:1357,1389` |
| C4 | INCOMPLETE | FR-13 has value evidence but no per-session intent label. | `tests/test_effectiveness.py:202` |
| C5 | INCOMPLETE | Three PRD success metrics have no computation or test: 2% reconciliation, 90% priced, and first report under 5 minutes. | `erg/history.py:1295` |
| C6 | INCOMPLETE (by design) | FEAT-001 desktop (DESK-01..08) is proposed and not buildable until its helper ADR and stories exist. | FEAT-001 |
| C7 | UNDERSPECIFIED | The TD-002 §7 import rules for `hub_*` are not enforced. The boundary checker covers only the four delivery modules and uses a hand-written stdlib list. | `scripts/check-delivery-boundaries.py:8-14` |
| C8 | UNDERSPECIFIED | The default `collect` and `sample` paths already run from a lone copy of `collect.py`. Route enrichment (`collect.py:385,611`) sits inside `except ImportError`, so a lone copy silently drops route rows, and only `--retained` (`collect.py:2063`, reached at `2145-2147`) fails without the package. Nothing tests the lone-file case. Separately, `collect.py --help` ran a real collection, because unknown arguments fell through to `collect` (fixed by #42). | `erg/collect.py:2084-2120` |

### Specified and untested

| ID | Class | Finding | Evidence |
|---|---|---|---|
| T1 | UNTESTED | FR-10: the UI flags unexplained-load hours, but no test asserts it. | `erg/static/index.html:145,561` |
| T2 | UNTESTED | FR-19: the lagged-correlation view and TRUST-02 (load stays in System) have no assertion. | `index.html:141` |
| T3 | UNTESTED | FR-8 and FR-9: no test covers the GPU, thermal, disk or memory counters or the istat ring-buffer archive. | `erg/collect.py:1807`, `tests/test_host_counters.py` |
| T4 | UNTESTED | FR-20: no test asserts the efficiency sample size or the unknown-cost share. `tests/test_effectiveness.py` asserts only per-PR `usage_status` (lines 236, 423). | `erg/work.py:1083` `effectiveness()`, `erg/static/unified.js` |
| T5 | UNTESTED | FR-16: no test covers the live gateway price override. | `tests/test_rate_refresh.py` |
| T6 | UNTESTED | The TD-002 "Python 3.8 only" rule for hub and delivery modules is not checked, apart from the Heavy 3.8 runtime job. | TD-002 |
| T7 | UNTESTED | `tests/test_placement.py` read the machine's shared rate catalog whenever `ERG_PRICE_LEDGER` was unset, so it failed on a machine with an erg state directory. | `erg/rates.py:99-106`; #41 |
| C9 | INCOMPLETE | CONTRACT-006 defines `host_metric` records and `delivery_protocol.py` accepts them, but nothing produces them: `report_delivery.py` excludes metric observations. FR-22's host-metric path is designed, not implemented. | `erg/report_delivery.py:384`, `tests/test_ldp_codec.py:89,130` |

### Advisory simplifications (not gaps)

- Replace the hand-written STDLIB set in `check-delivery-boundaries.py` with
  `sys.stdlib_module_names`, and fold the check into `scripts/quality.py rules`.
- Route the `collect.py` lazy `erg` imports through one guarded helper, so there
  is one place that defines how lone-file mode degrades.

## Work queue

Ranked. "Ready" means the slice closes a gap against an accepted spec or a
decision already made, needs no owner decision, and collides with no open PR.
Model: Sonnet for mechanical or reading-heavy work, Opus for judgement-heavy
work.

| # | Slice | Closes | Proof | Size | Model | Depends on | Files | State |
|---|---|---|---|---|---|---|---|---|
| 0 | `collect.py --help` prints usage and an unknown command exits 2, never collecting | C8 (safety part) | New `tests/test_collect_cli.py`, including a lone copy under a temp HOME | S | Opus | none | `erg/collect.py`, `tests/test_collect_cli.py` | PR #42 |
| 0a | Keep the placement tests off the machine's rate catalog | T7 | `tests.test_placement` passes with and without a machine catalog | S | Opus | none | `tests/test_placement.py` | PR #41 |
| 1 | Resolve the hub test scratch dir | A1 | Fails on main and passes with the fix under `TMPDIR=/tmp/`. Heavy macOS jobs green via `ci:full`. | S | Opus | none | `tests/test_hub_store.py` | PR #34 |
| 2 | This alignment and queue | all | Review | S | Opus | none | `docs/helix/06-iterate/alignment-2026-12-24.md` | PR #35 |
| 3 | CHANGELOG Unreleased section for #19..#33 | S4 | Review against `git log v0.1.0rc1..main` | S | Sonnet | none | `CHANGELOG.md` | PR #36 |
| 4 | Refresh the release audit | S3 | Review against `gh pr list` and `git rev-parse` | S | Sonnet | none | `docs/helix/04-build/release-audit.md` | PR #37 |
| 5 | Map every module in architecture.md | S1 | A loop over `erg/*.py` finds every name in the doc | M | Sonnet | none | `docs/helix/02-design/architecture.md` | PR #38 |
| 6 | PRD ID hygiene: give the hub requirement its own ID (FR-46), mark FR-21 deferred, record FR-22's host-metric path as designed | S6, S7 | Grep for dangling `FR-28` references; review | S | Opus | none | `prd.md`, ADR-004 (one line, merges cleanly with #30) | PR #39 |
| 7 | e2e tests for FR-10 unexplained load and FR-19 lag/TRUST-02 | T1, T2 | New Playwright tests pass in `npm test`; evidence gate | M | Sonnet | #1 (Heavy green) | `e2e/local.spec.js` or a new spec, test fixtures | Ready after #1 |
| 8 | Host-metric tests for GPU, thermal, disk, memory and the istat ring buffer | T3 | New unit tests pass | M | Sonnet | #1 | new `tests/test_host_metrics.py` | Ready after #1 |
| 9 | README `erg hub` section that follows the argparse help | S5 | Each command in the section resolves in `erg/cli.py` | S | Sonnet | after #30 decision (#30 adds hub commands) | `README.md` | Ready (describe main only) |
| 10 | Per-criterion evidence on US-001..003, and narrow the `@covers` tags to asserted criteria | S12 | Review; Playwright spec passes | S | Opus | none | `user-stories/US-00*.md`, `e2e/unified.spec.js` (comments only) | PR #40 |
| 11 | Heavy matrix `fail-fast: false` | A3 | Workflow run shows both macOS jobs complete | S | Sonnet | after #16/#17 merge (same files) | `.github/workflows/heavy.yml` | Ready, sequence after dependabot |
| 12 | Add `engines.node` to package.json | A4 | `npm ci` warns on a wrong Node | S | Sonnet | after #31 (same file) | `package.json` | Ready, sequence after #31 |
| 13 | Document the PR, Heavy and evidence tiers in quality-plan, plus a pointer from ADR-003 | A6 | Review | S | Sonnet | none | `docs/helix/04-build/quality-plan.md`, ADR-003 (clarifying note only) | Ready |
| 14 | Mark shipped and open self-hosted slices in the implementation plan | S2 | Review against #21, #23, #26, #27 | S | Sonnet | after #30 (same file) | `implementation-plan.md` | Blocked by #30 |
| 15 | Hub import-boundary rules in the boundary checker, using `sys.stdlib_module_names` | C7 | A planted bad import fails the rule | S | Opus | after #30 (adds hub modules, edits `quality_rules.py`) | `scripts/check-delivery-boundaries.py`, `scripts/quality_rules.py` | Blocked by #30 |
| 16 | Renumber the fixture TD to TD-003 and fix references | S9 (numbering only) | Grep for references | S | Sonnet | after #30 (references in `TD-002-self-hosted-server.md:214` and `implementation-plan.md:76`, both edited by #30) | `technical-designs/TD-002-scorecard-fixture.md`, citing docs | Blocked by #30 |
| 17 | FR-20 sample-size and FR-16 live-override tests | T4, T5 | New tests pass | M | Sonnet | #1 | `tests/` | Ready after #1 |
| 18 | `hub_access.py`: tokens, revocation, generations, resync | C1 | TD-002 §7 tests | L | Opus | #30 resolution | `erg/hub_access.py`, hub tests, `erg/cli.py` | Blocked by #30 |
| 19 | ADR-004 kill and restore tests | C2 | New recovery tests | L | Opus | #18 | `tests/test_hub_recovery.py` | Blocked |
| 20 | Governing FEAT or PRD addendum for placement, Orca limits, Fizeau archives and quota import | S10 | FR to code to test trace table | M | Opus | Q3 | `docs/helix/01-frame/` | Needs owner (Q3) |
| 21 | Lone-file collector test for the default `collect` path, and a decision on silent route-row loss | C8 | A test copies `collect.py` alone and collects from a fixture home | S | Opus | Q1 | `erg/collect.py`, new test | Needs owner (Q1) |
| 22 | Success-metric checks: 2% reconciliation, 90% priced, timed first report | C5 | CI job | M-L | Opus | Q4 | `erg/history.py`, `tests/`, `ci.yml` | Needs owner (Q4) |
| 23 | Versioned work-unit definition artifact | C3 | Loader test | M | Opus | Q5 | `erg/work.py`, data file | Needs owner (Q5) |
| 24 | e2e tests for US-001-AC3 (gap summary), US-002-AC3 (unassigned account usage) and US-002-AC4 (stale observations), then correct the `UF-002/implementation.md` test map | S12 | New Playwright tests pass | M | Sonnet | #34, #40 | `e2e/unified.spec.js`, fixture data, `UF-002/implementation.md` | Ready after #40 |
| 25 | Produce `host_metric` delivery records from metric observations | C9 | Delivery tests show metric observations reaching the spool | M | Opus | Q9 | `erg/report_delivery.py`, tests | Needs owner (Q9) |

Not queued: FEAT-001 desktop (C6) waits on its own ADR and stories, and FR-13
intent (C4) needs a requirement decision first.

## Owner questions

1. **Single-file collector.** Does "independently runnable" mean that
   `collect.py` copied alone must run, or only that it uses the stdlib inside
   the package? Today it is the second, because some subcommands import `erg`
   lazily. The default `collect` and `sample` paths already run from a lone
   copy. Route enrichment is silently skipped there, and only `--retained`
   fails. Recommendation: test the lone-file default path, and print one warning
   when route enrichment is unavailable instead of dropping route rows silently.
   The `--help` safety fix does not depend on this question; it is #42.
2. **FR-6 duplicate rule.** May the PRD sketch be rewritten to the
   identity-only rule that the code and `tests/test_core.py:69` enforce?
   Recommendation: yes. Token similarity produced false merges, and the test
   pins the stricter rule.
3. **Scope of unspecified features.** Are local placement, Orca limits, the
   Fizeau archives and quota import in product scope, and should they get FRs?
   Recommendation: yes, as one PRD addendum. The README alone governs them now.
4. **PRD success metrics.** Are 2% reconciliation, 90% priced and
   first-report-under-5-minutes still the targets to build checks for?
   Recommendation: keep the first two as computed reports, and drop the timed
   CI install in favour of the existing installed-consumer smoke test.
5. **FR-12 definition artifact.** Should the work-unit definition move out of
   the code into a versioned data file, as FR-12 says, or should FR-12 be
   relaxed to the embedded, versioned constant? Recommendation: relax FR-12. The
   constant is already versioned (`erg.work-effectiveness.v3`), and a loader
   adds a surface without a user.
6. **Document status promotions.** Promote CONTRACT-004, CONTRACT-005, the
   fixture TD and architecture.md from draft or proposed to accepted?
   Recommendation: yes for the two contracts and the fixture TD, because the
   code and tests back them. Leave architecture.md as draft until #30 settles
   the hub store.
7. **Dependabot for uv.** Add a uv ecosystem entry? It will open PRs weekly.
   Recommendation: yes, monthly, grouped.
8. **Open dependabot PRs #16 and #17.** Both have been green for 16 days.
   Recommendation: merge them, then let #31 rebase after #34 lands.
9. **Host-metric delivery.** Should erg build the `host_metric` producer now,
   so FR-22's designed path to Databricks carries host metrics, even though
   CONTRACT-006 is still draft? Recommendation: not yet. Accept CONTRACT-006's
   record shapes first, then build the producer as queue item 25.
