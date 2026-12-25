---
ddx:
  id: US-001
  type: user-stories
  authoring:
    home: repo
  links: [FEAT-002]
---

# US-001: Explain project spending

**Feature**: FEAT-002 — Unified reporting investigation
**Feature Requirements**: NAV-01/02/03, MEAN-01/02/03, TRUST-01/02
**PRD Requirements**: FR-18, FR-20, FR-25
**Priority**: P0

## Story

**As a** agent-heavy engineer
**I want** to explain project spending
**So that** I can make cost and capacity decisions from evidence.

## Context

Reports share scope and allocation. Missing evidence must remain distinguishable
from zero usage or zero expense. This story changes presentation, not accounting policy.

## Walkthrough

1. Open the relevant primary destination with the current scope.
2. Select the account, project or session of interest.
3. Inspect the summary, then follow the underlying evidence.
4. Return to the originating investigation with scope preserved.

## Acceptance Criteria

- [ ] **US-001-AC1** — Given a populated report, when I select a period and project and open its details, then the same backend, scope, allocation revision, token total and cost bases remain visible through folder, session and work drill-down.
  - Evidence (2026-12-25, `npx playwright test e2e/unified.spec.js`: 30 passed): `e2e/unified.spec.js` "project spending carries scope to a full session and browser Back restores it" asserts project scope, token total and Back/reload through project → session. Not yet asserted: allocation revision, cost bases, folder and work drill-down.
- [ ] **US-001-AC2** — Given subscription and metered usage, when I compare expense and rack-rate value, then separate values identify period, allocation basis, coverage and estimate ranges without summing rack value into expense.
  - Evidence (2026-12-25, `npx playwright test e2e/unified.spec.js`: 30 passed): `e2e/unified.spec.js` "project spending carries scope to a full session and browser Back restores it" asserts the Rack-rate value label; `e2e/unified.spec.js` "overview projects and accounts agree on canonical token usage and scope survives switching" asserts that the money API reports `available` (an API check, not a UI assertion). Not yet asserted: separate period, allocation basis, coverage and ranges, and that rack value is not summed into expense.
- [ ] **US-001-AC3** — Given missing rates, charges or project links, when I expand the gap summary, then affected counts, reasons and available corrective actions are shown; excluded amounts never become zero.
  - Evidence (2026-12-25, `npx playwright test e2e/unified.spec.js`: 30 passed): Not yet asserted: no test expands the gap summary or checks counts, reasons, actions or non-zero excluded amounts; the e2e tests only check that `#money-gaps` is visible.
- [ ] **US-001-AC4** — Given a stale, warming or unavailable report, when I open or refresh the investigation, then the last completed results and reporting-through time stay labeled, or a recoverable unavailable state preserves scope.
  - Evidence (2026-12-25, `npx playwright test e2e/unified.spec.js`: 30 passed): `e2e/unified.spec.js` "a failed refresh retains the last complete project results and offers recovery" asserts that after a 503 refresh `#cost-status` says previous completed results are retained and the project row remains; the Databricks denial test asserts the 403 text, backend label and URL path. Not yet asserted: the reporting-through time (no such label exists in `erg/static/index.html`), the stale and warming cases, the open path, any recovery action, and that the unavailable state keeps project and date scope.

## Edge Cases

Empty results offer a filter reset. Failed requests retain scope and expose retry.
Denied cloud access never falls back silently. Synthetic prototype figures are
illustrative, never operational evidence.

## Test Scenarios

| Scenario | AC ID | Input / State | Action | Expected Result |
|---|---|---|---|---|
| 1 | US-001-AC1 | a populated report | I select a period and project and open its details | the same backend, scope, allocation revision, token total and cost bases remain visible through folder, session and work drill-down |
| 2 | US-001-AC2 | subscription and metered usage | I compare expense and rack-rate value | separate values identify period, allocation basis, coverage and estimate ranges without summing rack value into expense |
| 3 | US-001-AC3 | missing rates, charges or project links | I expand the gap summary | affected counts, reasons and available corrective actions are shown; excluded amounts never become zero |
| 4 | US-001-AC4 | a stale, warming or unavailable report | I open or refresh the investigation | the last completed results and reporting-through time stay labeled, or a recoverable unavailable state preserves scope |

## Dependencies

FEAT-002; UF-002; existing ledger, accounting and project-allocation contracts.

## Out of Scope

Changing capture, pricing policy or subscription purchases. Prototype checks do
not establish production acceptance coverage; implementation must add behavioral
browser tests citing these AC IDs.
