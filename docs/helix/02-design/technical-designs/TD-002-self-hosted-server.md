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

A record has one identity everywhere: the existing `event_id` from `unified.normalize`,
which covers schema version, machine, kind and source ID. The sender, batch, hub, a resync
and a rejoined computer all use it unchanged as `record_id`. Fields are removed **before**
hashing: the sender reduces the observation, calls `unified.normalize` again, and sends the
new `content_hash`. The hub repeats that step and refuses a mismatch. The original hash
would neither match nor be safe to send, since it is a fingerprint of withheld fields.

Two computers holding the same conversation produce two records but one call. The existing
winner rule counts it once by agent and call ID.

### Batches and retry

The sender keeps two positions that never stand in for each other:

| Position | Meaning | Gaps |
|---|---|---|
| `observed_through` | Last local observation looked at, including skipped ones | Normal |
| `delivered_through` | Last `delivery_seq` acknowledged in this generation | Never |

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

**Resync** is the one recovery path. The hub issues a new, higher generation number; the
sender drops its pending batch, resets both positions and resends what it holds since
joining. A change to the field list also triggers it, because reduced content then differs
at the same revision. The hub keeps, per record, the highest pair of generation and
revision, so an older copy never replaces a newer one. If a second resync is demanded
within 24 hours, the sender stops and reports it.

### Offline, clocks and old versions

- **Offline:** the local ledger is the queue. Nothing expires, and collection never waits.
- **Clocks:** event times are UTC from the sending computer and are never rewritten. Each
  attempt carries `X-Erg-Sent-At`; the hub records the difference and status warns above
  two minutes. Ordering uses generation and revision, not clocks.
- **Versions:** upgrade the hub first. It accepts the current and previous batch protocol.
  `X-Erg-Version` is recorded so status can list computers that need upgrading.

## 3. What is sent

Usage figures only. One field list is used by the sender and checked again by the hub; an
extra field or record type fails the batch and nothing from it is stored or logged.

| Record | Fields |
|---|---|
| Call (`llm`) | `uid ts tool session model kind fresh_in cache_read cache_write out reasoning cache_write_5m cache_write_1h usage_kind` |
| Session | `uid ts last_ts tool session kind parent_session usage_status` |

Never sent: prompts, replies, tool input or output, titles, project names, folder paths,
repository addresses, branches, commits, file names, account or email details, reported
costs, and machine metrics. Project names are a question for the owner; a yes would be a
later version of the field list.

### Session IDs

Codex and Copilot readers start with a file or folder name as the session ID and keep it
when the log has no ID of its own (`erg/collect.py`, `collect_codex` and
`collect_copilot`); Claude does the same for a log without `sessionId`. A separator check
misses these. The rule is instead an exact shape per agent. Anything else is skipped whole
and counted by reason, never repaired or hashed.

| Agent | Session ID must fully match |
|---|---|
| `claude` | a lower-case UUID, or a subagent ID `[0-9a-f]{16,40}` |
| `codex` | a lower-case UUID |

- `uid` can embed the same fallback. After its first `:`, the rest must be
  `[A-Za-z0-9_-]{1,128}`, or the record's own session ID followed by `:` and
  `[A-Za-z0-9_.:-]{1,64}`. A session record's `uid` must be exactly `tool:session`.
- A non-empty `parent_session` that fails its agent's shape is sent as empty.
- `model` must match `[A-Za-z0-9][A-Za-z0-9._:@/-]{0,127}`, which refuses absolute paths.

A file whose name is itself a UUID still passes. For these agents that UUID is the session
ID, so it reveals nothing more. Any other agent, plus `local` and `gateway` records, is
skipped until a later slice adds its row here with a test.

Sending starts with usage from the moment of joining. `erg hub join --since DATE` includes
earlier retained usage, and changes nothing about what fields are sent.

## 4. Jobs, reviews and the scorecard

Dispatcher posts up to 500 records at a time to `/v1/work`; all are stored or none.

```json
{"records":[
 {"type":"job","job_id":"j-101","revision":2,"agent":"claude","model":"claude-opus-5-5",
  "started_at":1796086800,"finished_at":1796090400,"outcome":"finished",
  "sessions":[{"tool":"claude","session":"00000000-0000-4000-8000-000000000001"}]},
 {"type":"review","job_id":"j-101","round":1,"revision":1,"verdict":"pass",
  "reviewed_at":1796091000}]}
```

### Rules

1. **Time** is whole UTC seconds. Every range is half-open: it includes its start and
   excludes its end. `from` must be before `to`.
2. **A job** is identified by `job_id`. `agent`, `model` and `started_at` never change; a
   revision that changes one gets 409. `outcome` is `open`, `finished`, `failed` or
   `cancelled`. An open job has `finished_at: null`; any other has a time not before its
   start.
3. **A review round** is identified by `job_id` and `round`, counted from 1. A round has
   one verdict, `pass` or `changes`. If several people review a round, Dispatcher combines
   them before posting. A correction is a higher revision of the same round. A round may
   arrive before its job or before an earlier round.
4. **Revisions:** higher replaces, identical content is ignored, lower is ignored, and the
   same revision with different content gets 409.
5. **Period:** a job belongs to the one period containing its `started_at`, even if it
   finishes in the next. All its usage, time and reviews count there, so adjoining periods
   never count a job twice. A past row can still change while jobs are open or under review.
6. **Linking** uses agent and session ID only. A session belongs to the jobs that list it
   or, failing that, to those of its nearest listed ancestor through `parent_session`. If
   several different parents are recorded, it is unlinked. One candidate job gets all the
   session's calls. With several, a call goes to the only job whose
   `[started_at, finished_at)` contains it; an open job has no end. No match or more than
   one makes the call ambiguous and no job gets it.
7. **Unknown is never zero.** Token columns are null when a row has no calls. The
   `cost_*` columns are null if any call is unpriced or any job has no usage; the
   `known_cost_*` columns still show the priced part, and are null when nothing is priced.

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
| `seconds` | Total of `finished_at - started_at` for finished jobs |
| `known_cost_low_usd`, `known_cost_high_usd`, `unpriced_calls` | Priced part; calls with no price |
| `cost_low_usd`, `cost_high_usd` | Complete cost, or null under rule 7 |
| `jobs_without_usage` | Jobs with no linked call, including open and cancelled jobs |

`ambiguous_calls` counts calls in sessions touched by a job in the period, so it must not be
added across periods. Dollars are list-price estimates rounded to six places, not bills.

Use `session_usage.calls` for rows and `rates.load()`, `empty`, `value`, `add` and `finish`
for money; write no second winner or price rule. `rates.py` currently uses the newest price
for each model, whatever the call's date, so old periods can be repriced until settled.

[The golden fixture](TD-002-scorecard-fixture.md) fixes the input and expected numbers for
every rule above, and is built before any code.

**Dependency:** Dispatcher must know the agent's own session ID for each job. Without it,
jobs, reviews and time still work, while tokens and cost stay unknown.

### Keeping totals when calls are deleted

Proposed rule: keep individual calls for 90 days and keep scorecard totals for good. The
length is the owner's choice; the rule works the same for any length.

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
| `erg/hub_store.py` | Batches, revisions, jobs; one write transaction at a time | `store`, protocol, fields |
| `erg/hub_access.py` | `access.db`: tokens, revocations, generations | Standard library |
| `erg/hub_scorecard.py` | The scorecard query, settling and deletion | `session_usage`, `rates` |
| `erg/hub_http.py` | HTTPS routes and limits | hub store, access and scorecard |
| `erg/hub_send.py` | Local position, saved batch, retry, resync | fields, protocol, `delivery_client` |
| `erg/hub_service.py` | Install, upgrade, backup, restore, removal | hub store and access |

These live in `erg/` so the normal wheel installs them. They use only the standard library
and Python 3.8. Nothing in the existing package imports them except `cli.py`.
`hub.db` is a normal erg ledger plus `hub_*` tables. After each commit the hub must also
drain the existing call-winner queue, which otherwise grows without limit.

All writes take one process-wide lock and `BEGIN IMMEDIATE`, so they happen one at a time.
One transaction holds the revision entries, `store.ingest(..., transaction=False)`, the new
position and the receipt. A crash or full disk leaves all of them or none. A throwaway
check on the current code confirmed that both a raised error and SQLite's "disk is full"
roll back `llm`, `observations` and the winner queue together.

TLS handshakes run in worker threads with a timeout, so one stalled client cannot block
others. `delivery_client.HTTPS` needs an optional trusted-certificate argument. Logs contain
counts and error codes, never payloads or tokens.

## 8. Wire reference

Slice 1a copies this section into CONTRACT-006 as "Self-hosted profile". Where the two
differ for this profile, this section wins; the Databricks rules do not change.

| Route | Role | Success |
|---|---|---|
| `POST /v1/batches` | send | 202 with the CONTRACT-006 receipt |
| `GET /v1/delivery/status` | send | 200 with this computer's generation and `delivered_through` |
| `POST /v1/resync`, body `{}` | send | 200 with `{"destination_generation":"7"}` |
| `POST /v1/work` | dispatcher | 200 with `{"stored":1,"unchanged":0,"older":0}` |
| `GET /v1/scorecard?from=&to=` | dispatcher | 200, section 4 |
| `GET /healthz` | none | 200 with `{"status":"ok"}`, nothing else |

**Request framing.** Every POST needs exactly one decimal `Content-Length` and
`Content-Type: application/json`. Any `Transfer-Encoding`, including `chunked`, and any
`Content-Encoding` other than `identity` is refused and the connection closed. Batches are
at most 2 MiB and 500 items; work requests are at most 1 MiB and 500 records.

**Headers.** `Authorization: Bearer TOKEN` on every route but `/healthz`. Batches also need
`X-Erg-Batch-SHA256`, `X-Erg-Sent-At` (UTC seconds) and `X-Erg-Version`.

**Batch.** The CONTRACT-006 v1 envelope with these limits:

- `enrollment_id` is the hub's name for the computer, `installation_id` its `machine-id`,
  and `destination_generation` a decimal string. All three must match the token.
- `delivery_seq` starts at 1 in each generation and rises by one with no gap inside or
  between batches. `record_revision` is the local observation's sequence number.
- Every item carries `payload_json`. Split records (`chunk_*` fields) are refused; a usage
  record is far below the size that needs them.
- `record_kind` is `usage_evidence`. The payload has exactly `record_id`,
  `record_revision`, `record_kind` and `body`. The body has exactly `schema_version` (1),
  `machine`, `kind` (`llm` or `session`), `ts`, `payload` (the section 3 fields) and
  `content_hash`. `record_id` is the `event_id`.
- In the receipt, `materialized_through` and `projected_through` equal the last
  `delivery_seq` in the batch, because one commit does all three.

**Errors** have the body `{"error":"CODE"}` and nothing from the request. A failure at any
step stores nothing. A batch is checked in this order:

1. Framing and size, before the body is read.
2. Token, then role, also before the body is read.
3. Digest, JSON and envelope, then protocol version, then envelope identity.
4. Generation is current.
5. A batch ID already accepted in this generation: the same digest returns the original
   receipt and stops here; a different digest is a conflict.
6. `delivery_seq` follows the last one accepted.
7. Each record: kind, fields and ID shape; machine; recomputed `record_id` and hash; then
   revision conflict.
8. Free disk, then the write itself.

| Status and code | When | Sender does |
|---|---|---|
| 411 `length_required` | `Transfer-Encoding` present, or no `Content-Length` | Stop |
| 413 `too_large` | Over a size limit | Stop |
| 400 `bad_request` | Other framing, digest, JSON or envelope error; record ID or hash mismatch; bad query; bad work record | Stop |
| 401 `unauthorized` | Missing, unknown or revoked token | Stop |
| 403 `forbidden` | Wrong role, or another computer's identity in envelope or body | Stop |
| 400 `upgrade_required` | Batch protocol not supported | Stop |
| 409 `resync_required` | Generation is not current, or `delivery_seq` does not follow | Resync |
| 422 `unsupported_record` | Record kind, field or ID shape not in section 3, or split record | Keep batch, retry hourly |
| 409 `conflict` | Same batch ID, or same generation and revision, with different content | Stop |
| 503 `unavailable` | Busy, disk low or disk full | Back off, at most 5 minutes |

Work requests use steps 1 to 3 without the batch parts, then the section 4 rules. They
return only 400, 401, 403, 409 `conflict`, 411, 413 and 503.

**Work record limits.** `job_id` matches `[A-Za-z0-9_.:-]{1,128}`, `agent`
`[a-z0-9_-]{1,64}`, and `model` the section 3 pattern. `revision` and `round` are whole
numbers from 1. A job lists at most 64 different sessions, each passing its agent's shape.
Unknown or missing fields are refused.

**Exception to CONTRACT-006.** Its rule that one bad record must not block others does not
apply here. A 422 stops that computer until the hub is upgraded or the sender resyncs under
a changed field list; the local ledger keeps everything and status shows the reason.

Slices, tests and status are in the
[implementation plan](../../04-build/implementation-plan.md#self-hosted-server).
