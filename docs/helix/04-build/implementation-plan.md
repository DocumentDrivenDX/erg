---
ddx:
  id: erg.implementation-plan
  authoring:
    home: repo
  links: [prd, erg.architecture, erg.contract.001, erg.adr.004, TD-002]
---
# Local-first release candidate

## Scope

Release 0.1.0rc1 covers local agent usage, work and cost reporting, SQLite storage,
forward-only opt-in session history, and the loopback dashboard. Python 3.8+ on
macOS and Linux remains the portable runtime. Automatic collector/reporter service
installation is macOS-only. No third-party runtime dependencies are required.
Central delivery, managed fleet enrollment and desktop activity are experimental
or deferred; their broader specifications do not expand this release's promise.

## Acceptance

1. Build a source distribution and wheel with an explicit isolated backend.
2. Include static UI, lifecycle hooks, dated price snapshot and both licenses.
3. Install both wheel and source distribution into fresh environments outside the
   checkout. Verify CLI, fixture collection, reports, and loopback HTTP serving
   without credentials, source-tree imports, cloud services or runtime packages.
4. Run the unittest suite, delivery boundary check, and installed-package smoke
   check. CI exercises Python 3.8 and 3.12 on macOS and Linux.
5. Explain capture defaults, account/network reads, enrollment, retention,
   expiration and removal consistently in README, PRIVACY and CONTRIBUTING.
6. Commit source, tests and public documentation. Exclude generated bundles,
   local ledgers, credentials and machine-specific qualification evidence.

## Validation

See [release evidence](local-first-release.md) for results and limitations.
The release candidate is prepared for review; tagging, publishing and deployment
are separate operations.

## Quality adoption

ADR-003 and [quality-plan.md](quality-plan.md) govern the recurring local-first
quality gates. [quality-validation.md](quality-validation.md) records observed
adoption results, platform coverage floors and remaining explicit debt. The
initial release evidence remains historical; OTel is deferred by the operator.

## Self-hosted server

The owner accepted ADR-004 on 2026-12-12. The self-hosted server is governed by
[ADR-004](../02-design/adr/ADR-004-self-hosted-store.md) and
[TD-002](../02-design/technical-designs/TD-002-self-hosted-server.md). It is separate from
the local release and from the Databricks path, and changes neither. Every slice must pass
`make quality` without raising a baseline allowance.

Parts 1a and 1b supplied the contract and golden fixture used by 1c and 1d.

### Slice 1: one computer, one scorecard

Runs entirely on one development computer with invented data. Do the parts in order.

**1a. Contract.** Suits a small model.

- Edit only `docs/helix/02-design/contracts/CONTRACT-006-central-delivery.md`. Add one
  section, "Self-hosted profile (proposed)", before "Non-Normative Notes".
- Copy into it TD-002 section 8; the two positions and generation rules from "Batches and
  retry"; "Record identity"; the section 3 field and shape tables; and the section 4 rules.
  Change no value, add no rule, and leave the Databricks text alone.
- In TD-002, replace section 8 and the copied tables with links to the contract.
- Done when every route, header, limit, field, pattern, status and code appears once across
  the two documents, and a reviewer finds no choice left to the programmer.
- The PRD requirement for an optional self-hosted destination is added only if the owner
  accepts.

**1b. Golden fixture.** Suits a small model.

- Create `tests/fixtures/hub_scorecard_v1.json` by copying the JSON from the
  [fixture document](../02-design/technical-designs/TD-002-scorecard-fixture.md) unchanged.
- Create `tests/test_hub_fixture.py`, which checks the file only: it parses; keys and row
  lengths are as documented; every session ID, `uid` and `job_id` passes its TD-002 pattern;
  each review names a job; and each row's `jobs` equals the jobs in that period and group.
- Done when those pass. It must not calculate a scorecard or import any hub module.

| Part | Files | Done when | Small model? |
|---|---|---|---|
| 1c. Fields | `erg/hub_fields.py`, `tests/test_hub_fields.py` | Only listed fields survive; planted path, project, title and email text is absent; hash and hub record ID are recomputed from the reduced payload and opaque identities; session IDs taken from Codex and Copilot file or folder names are skipped, including names with no separator | Yes |
| 1d. Store and scorecard | `erg/hub_store.py`, `erg/hub_scorecard.py`, `tests/test_hub_store.py`, `tests/test_hub_scorecard.py` | Fixture checks 1 to 4 pass; the store tests below pass | Scorecard: yes. Store: no |
| 1e. Connect | `erg/hub_http.py`, `erg/hub_send.py`, `erg/delivery_client.py`, `erg/cli.py`, `tests/test_hub_end_to_end.py` | Over real loopback HTTPS, one fixture ledger sends, work is posted, and the scorecard returns the expected row; the wire tests below pass | No |
| 1g. Narrow layout | `erg/hub_calls.py`, `erg/hub_prices.py`, `erg/hub_store.py`, `erg/hub_scorecard.py`, `erg/hub_http.py`, `tests/hub_reference.py`, `tests/test_hub_comparison.py` | TD-002 section 9 without closing: random histories give the same output as the first version; fixture checks 1 to 4 pass | No |
| 1f. Mixed load | `scripts/measure-hub-load.py`, `tests/test_measure_hub_load.py` | ADR-005's hybrid gate: 9M FixedString(32) calls, 20k jobs, 0.5 CPU, 1.5 GB combined, on a quiet host. The 30-minute forseti run is not judged yet | Script and unit tests: yes. The gate run: no |

Part 1e creates its token and certificate in the test and runs only on numeric loopback
addresses. It reports `resync_required` and preserves pending bytes when the
server rejects a stale generation or position. Slice 2 adds the resync endpoint
and automatic recovery. Installation and enrollment follow in later slices.

**Named store tests (1d)**

| Test | Proves |
|---|---|
| `test_writes_happen_one_at_a_time` | Eight threads posting usage and work at once give exact totals and no locked-database error |
| `test_receipt_and_projection_commit_together` | An error after each step of the write leaves no receipt, position, session, call or total |
| `test_crash_before_and_after_commit` | A child process is killed just before and just after commit; the first leaves nothing, the second leaves everything, and a resend gives the same totals |
| `test_full_disk_stores_nothing` | With `PRAGMA max_page_count` reached, the request gets 503, nothing is stored, and the same bytes succeed once space returns |
| `test_replay_usage_batch` | Same batch twice returns the same receipt and unchanged totals; same ID with other bytes is a conflict |
| `test_replay_jobs_and_reviews` | Each kind posted twice, out of order, and with a lower revision changes nothing; same revision with other content is a conflict and stores none of its request |
| `test_one_record_identity` | A resync in a new generation keeps the row count; a copied call on two computers stays two records and one call |
| `test_older_generation_never_wins` | A lower generation or revision leaves the stored record unchanged |

**Named wire tests (1e)**

| Test | Proves |
|---|---|
| `test_machine_in_record_must_match_token` | A forged machine in one record of a valid batch gets 403 and stores nothing |
| `test_chunked_request_refused` | Any `Transfer-Encoding` gets 411 before the body is read; split records get 422 |
| `test_422_moves_neither_position` | Both positions and the saved bytes are unchanged; the same bytes succeed once accepted |
| `test_skipped_records_leave_no_delivery_gap` | Skipped observations advance only `observed_through`, and `delivery_seq` stays gap-free |
| `test_lost_receipt` | Dropping the first reply and resending gives the same totals and positions |

### Later slices

The hub keeps raw calls until slice 3 implements and verifies the 90-day deletion rule.

| Slice | Files | Acceptance tests | Small model? |
|---|---|---|---|
| 2. Join, revoke, resync | `erg/hub_access.py`, `hub_http.py`, `hub_send.py`, `cli.py`, `tests/test_hub_access.py` | Revoked token fails on the next request; active duplicate `machine-id` refused; a computer rolled back to an old copy resyncs with equal totals; a second resync within 24 hours stops; wrong certificate refused; role table enforced | No |
| 3. Run on Linux, keep and delete | `erg/hub_service.py`, `hub_scorecard.py`, `cli.py`, `tests/test_hub_service.py`, `tests/test_hub_retention.py` | Install, upgrade, rollback, backup and uninstall in a temporary home; `test_restore_refuses_newer_data`; `test_restore_keeps_revoked_access`; `test_restore_forces_resync`; `test_lost_access_file_fails_closed`; `test_totals_survive_deletion` (fixture check 5); `test_deleted_calls_do_not_return`; `test_open_job_keeps_its_calls`; skipped backup when disk is short; mixed load again | Unit files and backup: yes. The rest: no |
| 4. All computers | `hub_send.py`, `hub_service.py`, status, README and PRIVACY, `tests/test_hub_fleet.py` | Eight invented computers send at once with exact totals; a 30-day offline backlog catches up; a clock two hours wrong is reported; an older supported sender works; each further agent has a session-ID shape and test; scheduled sending on Linux and macOS | Agent shapes, status and docs: yes. The rest: no |
| 5. Host trial | Operator checklist under `docs/helix/04-build/` | Needs the owner's go-ahead. One computer for a week: hub stays under 512 MB, the disk budget is checked, the host's other service is as fast as before, and a restore is practised | No |
| 6. Dispatcher | Example client in `docs/`; Dispatcher's own repository | Posting twice changes nothing; the scorecard matches a hand count for one real week; jobs without a session ID are visible | Example: yes |
| 7. Only if wanted | Web page through SSH | Page is loopback only | Yes, after a design note |

Slices 1–4 need no access to the host. Slice 5 is the first with real data there.
