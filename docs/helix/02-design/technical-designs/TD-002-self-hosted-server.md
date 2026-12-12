---
ddx:
  id: TD-002
  status: proposed
  authoring:
    home: repo
  links: [erg.architecture, erg.central-delivery, erg.adr.004]
---
# Technical Design: self-hosted erg server

## Scope

`erg hub` is one small Python process that accepts usage figures from the owner's
computers, accepts job and review results from Dispatcher, and answers one scorecard
query. The store is SQLite ([ADR-004](../adr/ADR-004-self-hosted-store.md)). It is named
"hub" because `erg serve` and `erg/server.py` are already the local dashboard.

Not included: prompts and replies, user accounts, multiple owners, a public address,
high availability, or any change to the Databricks path. The hub never collects usage,
runs an agent or model, or calls another service.

```mermaid
flowchart LR
  C[Each computer: erg ledger] -->|erg hub send, HTTPS| H[erg hub on the host]
  D[Dispatcher] -->|jobs and reviews| H
  H --> S[(hub.db, SQLite)]
  S -->|scorecard| D
```

## 1. What is reused, and the seam

| Part | General: reuse | Databricks or Azure only |
|---|---|---|
| Wire format | `erg/delivery_protocol.py`: batches, digests, limits | — |
| Receiver | `receiver.py` rules: identity match, receipt, resend check | `auth.py` (Entra), `blob.py`, `function_app.py` |
| Processing | `unified.normalize`, `store.ingest`; SQLite reference in `canonical.py` | `processor.py`, `zerobus.py`, `ddl.py`, `ldp_*`, spool discovery, run gate |
| Reporting | `session_usage.py`, `rates.py`, the report modules | `databricks.py`, the fetch half of `cloud_dashboard.py` |
| Sending | HTTPS transport in `delivery_client.py` | Token helper and enrollment for managed Macs |

**The seam is the CONTRACT-006 batch.** Everything before it is shared; each destination
owns what follows. The hub checks a batch, applies it and commits it in one SQLite
transaction, so it needs no spool, staging table, scheduled job or second cursor. No
storage interface is added: there would be only one implementation on each side.

A separate sender is required. The existing delivery journal supports one destination
and, once enrolled, queues retained conversation bodies. The hub sender instead reads
the content-free `observations` table and never opens `history_events`.

A throwaway check confirmed the path: 500 reduced calls went through the existing wire
code and `report_delivery.apply` into a new ledger in 0.17 s. Resending them changed
nothing, and the same call arriving from a second computer was counted once.

## 2. Sending

### Login

On the host, `erg hub computer add NAME` prints a one-time join code containing the address,
the server certificate and a random 256-bit token. The owner runs `erg hub join` on the
computer and pastes it on standard input, so the token is not in shell history. Joining
assigns a random hub UUIDv4, which the sender persists for the enrollment. The
operator assigns a separate display label.

- The computer stores its token in a `0600` file; the hub stores only its SHA-256.
- The hub binds the token to the random hub ID and checks it against all batch records.
  The sender uses its local machine ID only to select eligible local observations.
- An already active hub ID is refused for a second enrollment. Rejoining after
  revoke retains that hub ID so history stays one line.
- Traffic is always HTTPS, even on the private network. `erg hub install` creates one
  self-signed certificate with `openssl`, and computers trust exactly that certificate.

### Record identity

This rule moved to the contract: see [CONTRACT-006, Self-hosted profile: Record
identity](../contracts/CONTRACT-006-central-delivery.md#record-identity).

### Batches and retry

The sender's two positions and the generation rule are contract rules now: see
[CONTRACT-006, Self-hosted profile: Sender positions and generations](../contracts/CONTRACT-006-central-delivery.md#sender-positions-and-generations).

1. `erg hub send` reads observations after `observed_through`, skips and counts those that
   are not eligible, reduces the rest, and numbers them from `delivered_through + 1`.
2. It saves the exact batch bytes and the `observed_through` value they reach.
3. It posts them. The hub stores and applies the batch in one transaction, then replies.
4. A matching receipt moves both positions in one local transaction. Any other result moves
   neither, and an uncertain one resends the same bytes.

A 422 therefore loses nothing: the hub stored nothing, both positions stay put, and sending
stops with a message. Because both sides use one field list and the hub is upgraded first,
a 422 means the hub is too old, not that one record is odd. The sender retries the same
batch hourly. There is no set-aside list.

The generation and resync rule is part of the same contract section: see [CONTRACT-006,
Sender positions and generations](../contracts/CONTRACT-006-central-delivery.md#sender-positions-and-generations).

### Sender configuration

Enrollment writes a private JSON file for `erg hub send --config PATH`. During
slice 1e tests supply that file directly. The sender requires a regular file
owned by the current user with no group or other permissions. Its fields are:

| Fields | Meaning |
|---|---|
| `origin`, `ca_file`, `token` | HTTPS origin, trust certificate path, and sender bearer token |
| `enrollment_id`, `installation_id`, `destination_generation` | Assigned wire identities and decimal generation string |
| `local_machine`, `ledger`, `state` | Local collector identity, source ledger path, and separate sender SQLite state path |

Paths can be relative to the configuration file. The sender reads only observations
from the source ledger. It attempts at most one batch per invocation and reuses
pending bytes on later invocations. Configuration and tokens are excluded from
output. Slice 1e requires numeric loopback endpoints.

### Offline, clocks and old versions

- **Offline:** the local ledger is the queue. Nothing expires, and collection never waits.
- **Clocks:** event times are UTC from the sending computer and are never rewritten. Each
  attempt carries `X-Erg-Sent-At`; the hub records the difference and status warns above
  two minutes. Ordering uses generation and revision, not clocks.
- **Versions:** upgrade the hub first. It accepts the current and previous batch protocol.
  `X-Erg-Version` is recorded so status can list computers that need upgrading.

## 3. What is sent

Usage figures only. One field list is used by the sender and checked again by the hub; an
extra field or record type fails the batch and nothing from it is stored or logged. The
field list itself is a contract rule now: see [CONTRACT-006, Self-hosted profile: Fields
and shapes](../contracts/CONTRACT-006-central-delivery.md#fields-and-shapes).

Never sent: prompts, replies, tool input or output, titles, project names, folder paths,
repository addresses, branches, commits, file names, account or email details, reported
costs, and machine metrics. Project names are a question for the owner; a yes would be a
later version of the field list.

### Session IDs

Codex and Copilot readers start with a file or folder name as the session ID and keep it
when the log has no ID of its own (`erg/collect.py`, `collect_codex` and
`collect_copilot`); Claude does the same for a log without `sessionId`. A separator check
misses these. The rule is instead an exact shape per agent. Anything else is skipped whole
and counted by reason, never repaired or hashed. The shapes themselves are contract rules
now: see [CONTRACT-006, Self-hosted profile: Fields and shapes](../contracts/CONTRACT-006-central-delivery.md#fields-and-shapes).

- Call and session UIDs follow the opaque identity rules in CONTRACT-006.
- A non-empty `parent_session` that fails its agent's shape is sent as empty.
- Model values follow the public catalog rule in CONTRACT-006.

A file whose name is itself a UUID still passes. For these agents that UUID is the session
ID, so it reveals nothing more. Any other agent, plus `local` and `gateway` records, is
skipped until a later slice adds its row here with a test.

UUID shape checks use the lower-case hexadecimal 8-4-4-4-12 form. Usage times are positive whole seconds. Optional token fields accept a
nonnegative SQLite integer or null. Optional labels use the collector's fixed values:
`main`, `subagent`, `review` and `compaction` for kind, and `observed`, `unknown`
and `summary_only` for usage status. Missing optional fields stay missing on the wire.

Sending starts with usage from the moment of joining. `erg hub join --since DATE` includes
earlier retained usage, and changes nothing about what fields are sent.

## 4. Jobs, reviews and the scorecard

Dispatcher posts records to `/v1/work`, within the limits given in [CONTRACT-006, Wire
reference](../contracts/CONTRACT-006-central-delivery.md#wire-reference); all are stored
or none.

```json
{"records":[
 {"type":"job","job_id":"00000000-0000-4000-8000-000000000101","revision":2,"agent":"claude","model":"claude-opus-5-5",
  "started_at":1796086800,"finished_at":1796090400,"outcome":"finished",
  "sessions":[{"tool":"claude","session":"00000000-0000-4000-8000-000000000001"}]},
 {"type":"review","job_id":"00000000-0000-4000-8000-000000000101","round":1,"revision":1,"verdict":"pass",
  "reviewed_at":1796091000}]}
```

### Rules

The work, review and scorecard rules are contract rules now: see [CONTRACT-006,
Self-hosted profile: Work, review and scorecard rules](../contracts/CONTRACT-006-central-delivery.md#work-review-and-scorecard-rules).

Times in work and scorecard queries may be any signed SQLite integer UTC
second. Session links are an unordered set. Lower work revisions are ignored before
checking immutable fields. A missing or empty parent is no parent evidence. Several
distinct non-empty parents block inheritance, and a directly listed session still uses
its own jobs. A competing job counts for attribution even when it started outside the
requested period.

### Result

`GET /v1/scorecard?from=EPOCH&to=EPOCH` returns `from`, `to`, `ambiguous_calls` and `rows`,
sorted by agent then model as Dispatcher declared them. Usage stays in its job's row even
when a subagent used another model. `erg hub scorecard --days 30` prints the same result.

| Column | Definition |
|---|---|
| `jobs`, `finished` | All jobs; jobs with outcome `finished` |
| `first_reviewed`, `passed_first` | Jobs with a round-1 verdict; those where it was `pass` |
| `rework_jobs`, `rework_rounds` | Jobs with any `changes` verdict; number of those verdicts |
| `calls`, `fresh_in`, `cache_read`, `cache_write`, `out` | Linked usage, never added together |
| `other_model_calls`, `other_model_jobs` | Calls and jobs whose model was reduced to `other` |
| `unknown_token_calls` | Linked calls with missing or null main token fields |
| `seconds` | Total of `finished_at - started_at` for finished jobs |
| `known_cost_low_usd`, `known_cost_high_usd`, `unpriced_calls` | Priced part; calls with no price |
| `cost_low_usd`, `cost_high_usd` | Complete cost, or null under [the work rules](../contracts/CONTRACT-006-central-delivery.md#work-review-and-scorecard-rules), rule 7 |
| `jobs_without_usage` | Jobs with no linked call, including open and cancelled jobs |

`ambiguous_calls` counts calls in sessions touched by a job in the period, so it must not be
added across periods. Dollars are list-price estimates rounded to six places, not bills.

Read eligible copies using `session_usage.CALL_COLS` and apply the CONTRACT-006
listed-session preference before the existing winner order. Use `rates` to value
calls and aggregate prices. The rate card uses the newest price for each model,
so standard calls can be repriced until settled. A review call saves its first
valuation based on its own parent session, together with its model basis, per
machine and call revision in the same write transaction. A fallback estimate from
other parent sessions is provisional. Later usage from the call's own parent can
supply the durable valuation. A corrected call revision recomputes its basis.
Settling and deletion must keep the basis as long as its review call is retained.

[The golden fixture](TD-002-scorecard-fixture.md) fixes the input and expected numbers for
every work rule, and is built before any code.

**Dependency:** Dispatcher must know the agent's own session ID for each job. Without it,
jobs, reviews and time still work, while tokens and cost stay unknown.

### Keeping totals when calls are deleted

ADR-004 sets raw call retention at 90 days and keeps scorecard totals indefinitely.

1. A job is settled once it is not open and finished more than 90 days ago. The daily task
   saves its call count, tokens, known cost and unpriced count. When the last job on a
   session settles, that session's ambiguous count is saved once and stays fixed. From then
   on the scorecard reads those saved values. Its sessions and finish time can no longer
   change (409); reviews still can.
2. A call is deleted when it is more than 90 days old and no unsettled job can claim its
   session. Its copies, revision entry and observation go in the same transaction.
3. A call that already meets rule 2 on arrival is acknowledged and counted, but not stored,
   so a resync cannot bring deleted calls back. Usage that arrives after a job is settled
   does not change it.

Jobs, reviews and session links are small and kept. A job left open keeps its calls, so
status lists jobs open for more than 90 days. SQLite reuses the freed space, so the file
levels off without being rebuilt.

## 5. Who can read it

| Token role | Can do |
|---|---|
| `send`, one per computer | Send its own usage; see its own status |
| `dispatcher` | Write jobs and reviews; read the scorecard |

Dispatcher's token comes from `erg hub token add dispatcher` and is revoked the same way.
There is no web login. The owner reads with `erg hub scorecard` and `erg hub status` over SSH.

The existing web page stays off on the host. If wanted later, it can run against the hub
ledger on `127.0.0.1` and be opened through `ssh -L`. It must never bind to the network,
because it has no login. Even on loopback, any program running on the host could read it.

## 6. Running on the host

| Item | Design |
|---|---|
| Program | Wheel in its own environment, `~/.local/share/erg-hub/venv-VERSION`; no third-party packages |
| Data | `hub.db` (usage and jobs) and `access.db` (tokens, revocations, generations) in `~/.local/share/erg-hub/`; folder `0700`, files `0600`, local disk |
| Service | `~/.config/systemd/user/erg-hub.service`, running as the owner, `Restart=on-failure` |
| Limits | `MemoryMax=512M`, `CPUQuota=50%`, `Nice=10`, idle disk priority, at most 8 requests at once |
| Address | Private-network address and port given at install; refuses `0.0.0.0` and a port in use |
| Disk guard | New data gets 503 below 5 GB free; a backup is skipped, with a warning, unless the ledger's size plus 5 GB is free |
| Disk budget | Nine times `hub.db` (live, seven backups, one being written) plus 1 GB for the write-ahead log; see ADR-004 |

- **Install:** `erg hub install --bind ADDRESS --port PORT` creates the certificate,
  database and service, then checks `/healthz`. To run without a login session, the host needs
  `loginctl enable-linger` once; the installer reports this and does not change it.
- **Upgrade:** stop, back up, install the new version beside the old one, switch the service,
  and check health. To roll back, use the old version with that backup.
- **Backup:** a daily user timer runs `erg hub backup`. It uses SQLite's online copy of
  `hub.db`, checks the result, and keeps seven. A second computer copies that folder; the
  hub holds no credential for another computer. Backups contain no tokens or keys.
- **Restore:** stop, run `erg hub restore FILE`, start.
  - It checks the file, and refuses if the live `hub.db` is healthy and has received
    anything since the backup. `--discard-newer` overrides that; the replaced file is kept.
  - It replaces `hub.db` only. `access.db` is never backed up or rolled back, so a revoked
    token stays revoked.
  - Before the swap it marks every computer as needing a resync in `access.db`. Generation
    numbers come from one counter there that only rises, so no computer can continue from a
    position the restored file does not know.
  - Dispatcher resends jobs and reviews changed since the backup.
- **If `access.db` is lost too**, every token stops working and computers rejoin. The new
  counter starts above the highest generation in `hub.db`. After a rebuild, Dispatcher
  sends jobs before computers resync, so old calls those jobs need are not skipped.
- **Removal:** `erg hub uninstall` stops and deletes the service and timer, and prints the
  data folder without deleting it. `erg hub leave` stops a computer sending and deletes its
  token.

If the host is lost without a backup, computers can resend the usage they still hold. Jobs,
reviews and usage from retired computers would be gone.

## 7. Components

| Module | Responsibility | May import |
|---|---|---|
| `erg/hub_fields.py` | Allowlist and reduction, shared by both sides | `unified` |
| `erg/hub_store.py` | Batches, revisions, jobs; one write transaction at a time | `store`, `call_projection`, `rates`, `session_usage`, protocol, fields |
| `erg/hub_access.py` | `access.db`: tokens, revocations, generations | Standard library |
| `erg/hub_scorecard.py` | The scorecard query, settling and deletion | `session_usage`, `rates`, fields |
| `erg/hub_http.py` | HTTPS routes and limits | hub store, access and scorecard |
| `erg/hub_send.py` | Local position, saved batch, retry, resync | fields, protocol, `delivery_client` |
| `erg/hub_service.py` | Install, upgrade, backup, restore, removal | hub store and access |

These live in `erg/` so the normal wheel installs them. They use only the standard library
and Python 3.8. Nothing in the existing package imports them except `cli.py`.
`hub.db` is a normal erg ledger plus `hub_*` tables. The hub drains the existing
call-winner queue before the receipt commits so projection failures roll back with
the receipt and a retry can safely apply the same bytes.

All writes take one process-wide lock and `BEGIN IMMEDIATE`, so they happen one at a time.
One transaction holds the revision entries, `store.ingest(..., transaction=False)`, the new
position and the receipt. A crash or full disk leaves all of them or none. A throwaway
check on the current code confirmed that both a raised error and SQLite's "disk is full"
roll back `llm`, `observations` and the winner queue together.

Generations use the decimal spelling issued by the hub. A higher generation can start
at delivery sequence 1 and its revisions take precedence over all earlier generations.
A newer usage revision replaces the complete reduced observation, including a
downward correction to usage. The local ledger's streamed-fragment merge rules apply
before sending, while the existing winner rule still chooses across computers.

Each worker has a ten-second deadline from the start of its TLS handshake through
the end of request headers and body. The hub checks the token and role before
reading a body. `delivery_client.HTTPS` accepts a TLS context created by the hub
sender from its trust certificate. Request payloads and tokens stay out of logs.

## 8. Wire reference

Slice 1a moved this section into the contract as [CONTRACT-006, Self-hosted profile
(proposed)](../contracts/CONTRACT-006-central-delivery.md#self-hosted-profile-proposed).
Where the Databricks rules and this profile differ, the profile wins; the Databricks rules
do not change. The routes, framing, headers, batch limits, error order, status codes and
work record limits are defined there.

Slices, tests and status are in the
[implementation plan](../../04-build/implementation-plan.md#self-hosted-server).

## 9. Proposed storage layout

Status: proposed with [ADR-004's change](../adr/ADR-004-self-hosted-store.md#proposed-change-2026-12-12-keep-sqlite-replace-the-layout).
If accepted, it replaces these statements above: section 1's reuse of `store.ingest`,
`unified.record` and the winner queue on the hub; section 4's reads through `session_usage`;
section 7's "`hub.db` is a normal erg ledger"; and the eight-request limit in section 6.
The wire contract, work rules and sender do not change.

### What the server must keep

| To do this | It needs |
|---|---|
| Ignore repeats, accept corrections | Per call and computer: a key, the generation, the revision and a short content hash |
| Count a call once across computers | Every computer's copy of the call, found by the same key |
| Give exact scorecards | Session, time, model and token counts per copy; parents per session; jobs and reviews |
| Answer quickly while receiving | Totals per session |
| Delete after 90 days | Calls stored in day order |

It does not need the observation JSON, the 64-character record ID (the key replaces it), a
winner table, or the receipt text, which can be rebuilt.

### Tables

| Table | Row | Keys and indexes |
|---|---|---|
| `calls` | One per call and computer: time, revision, generation, 8-byte hash, seven token counts, flags, and small numbers for computer, session and model | `id` is the event day followed by a counter, so new rows go at the end and old days are one range. Unique `(key, source)`; index on `session`. `key` is the first 16 bytes of SHA-256 of the call ID |
| `usage` | Totals per session, model and price shape | That triple |
| `shared` | Calls seen in more than one session | `key` |
| `sessions`, `session_copies` | Session ID in binary and its agreed parent; each computer's evidence | Session ID; parent; `(session, source)` |
| `jobs`, `job_sessions`, `reviews` | Columns instead of JSON | Job ID; start time; session |
| `review_prices` | First valuation of a `codex-auto-review` call, as now | Call |
| `sources`, `models` | Computer with generation and position; model names | ID |
| `receipts` | Batch ID, digest, first and last sequence | `(source, generation, batch)` |

The **price shape** is the price tier plus whether cache reads, cache writes and unknown
tokens are present. Prices are linear inside one shape, so totals can be priced exactly and
repriced later. If a new price card moves a tier boundary, rebuild that model's totals from
`calls`. This is impossible for calls already deleted, so settled jobs keep their saved price.

### Writing

1. Receive, check and parse one batch at a time. Others wait with their body unread, inside
   the existing deadline. Allow 16 connections, so scorecards and work always find a place.
   When none is free, reply 503 as CONTRACT-006 says instead of closing the connection.
2. One writer keeps its connection open, with a 64 MB cache, temporary data in memory,
   `synchronous=FULL` and a checkpoint at 64 MB.
3. Look up existing copies by key. Refuse conflicts before writing anything.
4. Write the calls. For each, subtract the old winner from its session's total and add the
   new one. A call whose eligible copies are in different sessions leaves the totals and goes
   into `shared`.
5. Write position and receipt, then commit. Calls, totals and receipt stand or fall together.

### Reading

Follow the selected jobs to their sessions and subagents. A session with one candidate job
adds its totals. A session with several jobs, and every shared call, is worked out call by
call under the existing rules. This took 0.08 CPU seconds for 5,000 jobs and 250,000 calls.

### Deleting

The settling rules in section 4 stay. Settling a job saves its figures. Then delete calls by
day range, except those an unsettled job can still claim. Session totals may stay, as they
are small. Late corrections to a deleted call are acknowledged and not stored, as now.

### What stays from pull request 21, and the work

| Part | Result |
|---|---|
| `hub_fields.py`, `hub_send.py`, `delivery_protocol.py`, the contract, the golden fixture | Unchanged |
| `hub_store.py` | Batch checks and work validation stay. The schema, usage writing and work storage are rewritten |
| `hub_scorecard.py` | Job counting, ownership rule and output stay. Session walking and call reading are rewritten |
| `hub_http.py` | Small change: one batch at a time, one writer, 16 connections, 503 when full |
| Tests | Of 63 store, scorecard and end-to-end tests, 18 name the old tables and need editing. Add the random comparison as a test |
| `scripts/measure-hub-load.py` | Keep the load part; its seed must be rewritten |

This is one medium slice, about 500 to 700 changed lines of source: an estimated three to
five working days including tests and a repeated load test. There is no real data to migrate.
Do it before slice 2, because settling, backup and restore would otherwise be built on tables
that are about to go.

Until then, an index on `llm(tool, uid)` makes the merged scorecard usable for small tests.
