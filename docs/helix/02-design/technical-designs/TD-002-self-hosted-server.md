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
reports that computer's existing erg `machine-id`, which the hub binds to the token.

- The computer stores its token in a `0600` file; the hub stores only its SHA-256.
- The hub takes the computer's identity from the token. Every record in a batch also names
  a machine inside its payload; if any differs from the bound `machine-id`, the whole batch
  gets 403. The sender skips and counts records its ledger scraped from other machines, so
  each computer sends only for itself.
- A `machine-id` already bound to another active computer is refused, which catches cloned
  disks. Rejoining after a revoke keeps the same `machine-id`, so history stays one line.
- `erg hub computer revoke NAME` takes effect on the next request and keeps past data.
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

- `uid` can embed the same fallback. After its first `:`, the rest must be
  `[A-Za-z0-9_-]{1,128}`, or the record's own session ID followed by `:` and
  `[A-Za-z0-9_.:-]{1,64}`. A session record's `uid` must be exactly `tool:session`.
- A non-empty `parent_session` that fails its agent's shape is sent as empty.
- `model` must match `[A-Za-z0-9][A-Za-z0-9._:@/-]{0,127}`, which refuses absolute paths.

A file whose name is itself a UUID still passes. For these agents that UUID is the session
ID, so it reveals nothing more. Any other agent, plus `local` and `gateway` records, is
skipped until a later slice adds its row here with a test.

The call UID prefix is the supported collector's fixed prefix, `c` for Claude or
`x` for Codex. The session-qualified form uses that prefix followed by the exact
session ID and suffix. UUID shape checks use the lower-case hexadecimal 8-4-4-4-12
form. Usage times are positive whole seconds. Optional token fields accept a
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
 {"type":"job","job_id":"j-101","revision":2,"agent":"claude","model":"claude-opus-5-5",
  "started_at":1796086800,"finished_at":1796090400,"outcome":"finished",
  "sessions":[{"tool":"claude","session":"00000000-0000-4000-8000-000000000001"}]},
 {"type":"review","job_id":"j-101","round":1,"revision":1,"verdict":"pass",
  "reviewed_at":1796091000}]}
```

### Rules

The work, review and scorecard rules are contract rules now: see [CONTRACT-006,
Self-hosted profile: Work, review and scorecard rules](../contracts/CONTRACT-006-central-delivery.md#work-review-and-scorecard-rules).

Work model names use the model-name pattern in section 3. The contract's reference to a
session-ID pattern for that field is a cross-reference error, as shown by the golden
fixture. Times in work and scorecard queries may be any signed SQLite integer UTC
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
| `unknown_token_calls` | Linked calls with missing or null main token fields |
| `seconds` | Total of `finished_at - started_at` for finished jobs |
| `known_cost_low_usd`, `known_cost_high_usd`, `unpriced_calls` | Priced part; calls with no price |
| `cost_low_usd`, `cost_high_usd` | Complete cost, or null under [the work rules](../contracts/CONTRACT-006-central-delivery.md#work-review-and-scorecard-rules), rule 7 |
| `jobs_without_usage` | Jobs with no linked call, including open and cancelled jobs |

`ambiguous_calls` counts calls in sessions touched by a job in the period, so it must not be
added across periods. Dollars are list-price estimates rounded to six places, not bills.

Use `session_usage.calls` for rows and `rates.load()`, `empty`, `value`, `add` and `finish`
for money; write no second winner or price rule. `rates.py` currently uses the newest price
for each model, whatever the call's date, so old periods can be repriced until settled.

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
| `erg/hub_store.py` | Batches, revisions, jobs; one write transaction at a time | `store`, `call_projection`, protocol, fields |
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

TLS handshakes run in worker threads with a timeout, so one stalled client cannot block
others. `delivery_client.HTTPS` needs an optional trusted-certificate argument. Logs contain
counts and error codes, never payloads or tokens.

## 8. Wire reference

Slice 1a moved this section into the contract as [CONTRACT-006, Self-hosted profile
(proposed)](../contracts/CONTRACT-006-central-delivery.md#self-hosted-profile-proposed).
Where the Databricks rules and this profile differ, the profile wins; the Databricks rules
do not change. The routes, framing, headers, batch limits, error order, status codes and
work record limits are defined there.

Slices, tests and status are in the
[implementation plan](../../04-build/implementation-plan.md#self-hosted-server).
