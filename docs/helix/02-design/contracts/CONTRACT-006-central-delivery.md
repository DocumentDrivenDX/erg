---
ddx:
  id: erg.central-delivery
  status: draft
  authoring:
    home: repo
  links: [prd, erg.architecture, erg.contract.001, erg.project-hierarchy, erg.incremental-project-rollups]
---
# Central session delivery and administration contract

**Contract ID**: CONTRACT-006
**Type**: HTTP API, event and data schema
**Version**: proposed v1

## Purpose

Define lightweight full-content delivery from enrolled collectors to the private
Databricks corpus, independent of the server-side ingestion mechanism. This
contract governs proposed interfaces, not production deployment or export approval.

## Scope and Boundaries

- Producers: standard-library-only erg collectors on Intune-managed Macs receiving
  `as-agent`; local SQLite remains authoritative during disconnection.
- Consumers: an authenticated write-only broker, durable central spool, canonical
  processor, Unity Catalog reporting and authenticated administration.
- Only Erik is an ordinary human reader/administrator. Service identities receive
  scoped processing privileges; privileged platform recovery remains possible.
- Infrastructure owns enrollment/authentication, private hosting/storage, effective
  access and the forwarding capability spike. Erg owns envelope/schema, local
  outbox, reconciliation and reporter semantics.
- No central deployment, existing-body export, native-history backfill or retention
  deletion is authorized by writing this contract. Apply the existing private
  production catalog/access hold before any real-content export.

## Normative Surface

### Central deployment profile and qualification

The selected live ingestion path remains native Zerobus REST. The synthetically qualified
isolated landing schema is `erg.zerobus_landing`, target `delivery_items_raw`,
with its own managed storage root. `ingest_schema` selects only that raw target;
it MUST NOT change the private acceptance spool, control volumes or canonical
`erg.telemetry` namespace. The original attempted raw table MUST NOT be recreated
or deleted to adopt the new landing schema. The existing 18 Gateway core columns
and five Erg extensions remain unchanged; raw session records remain separate.

Infrastructure owns the reviewed storage/network reachability change, UC schema,
locations, bindings and grants. Erg owns table/view migrations and its single
finite job. Storage endpoint reachability does not confer data authorization.
A regional service tag is not workspace identity, and NSP Learning/Transition
MUST NOT be represented as Enforced. No network plan, DDL preparation or schema
compatibility result alone qualifies insert or actual row materialization.

Only after infrastructure's concrete network-change review and provisioning may
the job migrate the new target and reconcile the four accepted synthetic batches.
The broker and pilot client can stay disabled for that step. Qualification MUST
prove actual Zerobus insert, Delta visibility, all 16 delivery items/eight immutable
revisions/seven current heads, exact hashes/chunk reconstruction/source order,
canonical deduplication and identical finite replay. Only then briefly reopen the
exact synthetic identity for signed status/receipt replay and revoke/close again.
Accepted/materialized/projected acknowledgements remain distinct. Real-content
export, fleet enrollment, retained import and deletion remain gated.

### Enrollment and wire transport

Collectors MUST use HTTPS with an enrollment-scoped credential. The broker MUST
validate issuer, audience, immutable subject, active enrollment and installation
binding. A hostname, email, serial or submitted enrollment ID is not authentication.
Silent Mac bootstrap, rotation and revocation MUST pass the infrastructure spike.
Collectors MUST NOT receive shared administrator credentials or corpus SELECT.

`POST /v1/batches` accepts `application/json` UTF-8, without request compression in
v1. Initial limits are 500 items and 2 MiB of complete encoded request bytes.
The client MUST persist exact request bytes before submission and send their
SHA-256 as `X-Erg-Batch-SHA256`. Duplicate retries MUST reuse the same bytes/ID.

| Field | Type | Required | Rule |
|---|---|---|---|
| `protocol_version` | integer | yes | Exactly 1. |
| `batch_id` | UUID string | yes | Unique within enrollment; immutable bytes/digest. |
| `enrollment_id` | opaque string | yes | Must match authenticated enrollment. |
| `installation_id` | opaque string | yes | Stable persisted collector identity bound at enrollment. |
| `destination_generation` | opaque string | yes | Server-issued data-plane generation; not a caller-selected catalog. |
| `items` | array | yes | 1..500 items, ordered by delivery sequence. |

Each item has these fields:

| Field | Type | Required | Rule |
|---|---|---|---|
| `delivery_seq` | positive int64 | yes | Monotonic per enrollment/generation; allocated transactionally. |
| `record_id` | nonempty string | yes | Stable erg identity; never a fake Gateway identity. |
| `record_revision` | positive int64 | yes | Monotonic per record; corrections/tombstones are new revisions. |
| `record_kind` | enum string | yes | session_event, inference_observation, usage_evidence, work_evidence, account_evidence, quota_evidence, host_metric, observed_resource, content_tombstone. |
| `record_sha256` | 64 lowercase hex | yes | SHA-256 of full reconstructed `payload_json` UTF-8 bytes. |
| `payload_json` | JSON-object string | unchunked | Contains identity, kind and all semantic fields; redundant identities must agree with the envelope. |
| `chunk_index` / `chunk_count` | integer | chunked | Zero-based index, positive total; both required. |
| `chunk_base64` | base64 string | chunked | At most 512 KiB decoded; payload and chunks are mutually exclusive. |
| `chunk_sha256` | 64 lowercase hex | chunked | Digest of decoded chunk bytes. |
| `record_bytes` | positive int64 | chunked | Full reconstructed byte length, initially at most 64 MiB. |

Within enrollment + destination generation, each `delivery_seq` MUST bind
immutably to record ID/revision, chunk index and digest, even across different
batch IDs. A different item reusing the sequence is a 409 conflict. The broker may store immutable bindings in bounded CAS shards (initially 512 sequences); every conditional update preserves existing bindings. A batch is acknowledged only after its exact body, all shard claims and the immutable accepted marker are durable. Partial shard writes after a crash are reservations, not accepted batches. A reinstall
MUST recover its prior identity/journal or obtain a new server-issued generation;
it MUST NOT restart sequence 1 within an existing generation. Previous-generation
gaps remain visible; reinstall does not declare missing data complete.

A chunk is an item with its own `delivery_seq`. All chunks share the record key,
revision, count, length and full digest. Reconstruction concatenates indices in
order and verifies every digest, UTF-8, identity and JSON schema. Conflicting
chunks are errors. Partial records MUST remain incomplete and MUST NOT appear as
complete conversations, inference or usage. Oversize records remain local with
explicit unsupported-size diagnostics; never truncate or silently discard them.
Limits are capability-spike gates before feature implementation; version changes
or server-advertised lower bounds must not silently strand supported local events.

The local capture transaction MUST persist each new revision and corresponding
outbox item atomically. `history_events.seq` alone is not a revision cursor:
updates to an existing event retain its original row sequence. A dedicated
monotonic delivery sequence and revision journal are required.

### Acceptance, materialization and replay

A `202` response MUST mean the exact immutable batch bytes and digest are durably
committed to central storage. Ephemeral Function/App memory or a scheduled task
is insufficient. Conditional storage creation makes batch ID/digest replay safe.
A lost response requires resubmitting identical bytes. The server MUST reconcile
spooled batches independently of notification delivery.

```json
{"protocol_version":1,"batch_id":"123e4567-e89b-42d3-a456-426614174000","batch_sha256":"<matching-request-digest>","enrollment_id":"enrollment-a","destination_generation":"pilot-1","state":"accepted","accepted_delivery_seqs":[1],"materialized_through":0,"projected_through":0}
```

Acceptance means durable spool only, not queryability. The response MUST bind
receipt to the authenticated enrollment, batch digest and destination generation.
A client MUST NOT advance progress on a mismatched/missing receipt. Accepted item
ranges/sets are immutable receipts; a contiguous accepted cursor MUST NOT jump a
hole. Repeated identical batches return the same accepted-item set.

`GET /v1/delivery/status` returns only that enrollment's receipts, missing ranges,
materialized cursor, projected cursor and generation. It MUST NOT expose another
enrollment's records. Receipt listings use `limit` 1..500 and an opaque snapshot/generation-bound `cursor`; responses include `next_cursor`. Materialization requires verified complete records in the
owned data plane; projection requires the corresponding canonical publication.
For a chunked record, every item's materialized disposition requires verification
of the complete manifest and all chunks; mere chunk presence is insufficient.
Each materialized item receives a durable projection disposition: `applied`,
`not_applicable`, or an explicit unresolved/error state. `projected_through`
advances contiguously across `applied` and policy-versioned `not_applicable` only.
A known raw-only record may be `not_applicable`; unsupported formats, processing
failures or incomplete evidence MUST NOT use that disposition to hide a gap.

Generation changes require explicit replay/reconciliation, never a silent cursor
reset. Central deduplication uses enrollment + record ID + revision + digest.
Older revisions do not replace newer ones; tombstones dominate older content.
A repeated identity/revision with a different digest is a persistent conflict.

Default content enrollment is forward-only. Existing local event identities at
the central enrollment boundary are ineligible for automatic body upload, even
if later metadata repair changes their revision. Exporting a retained range
requires a separate explicit rollout policy. New restored-context events retain
their provenance and never become new metered inference. No upstream log reread
is an implicit upload or installation step.

Local and spool expiration MUST NOT silently discard unaccepted or unmaterialized
content. Spool retirement requires verified materialization and the selected
retention/recovery policy. Content tombstones retain identity/revision evidence
and prevent replay resurrection. The retention period remains a rollout decision;
unset policy MUST NOT trigger automatic deletion.

### Canonical session and inference data

Owned logical schemas are `erg.ingest`, `erg.telemetry`, `erg.admin` and
`erg.reporting`. Collectors do not choose physical tables. Gateway-managed payload
and usage tables MUST NOT be modified by erg.

`session_events` preserves full native conversation/tool bodies independently of
inference: enrollment/machine/installation, agent/native session/parent/entry IDs,
record/revision, source order, event/capture/ingestion times, parser version,
content hash, body availability, reconstructed/synthetic provenance and expiry.
Source order is independent of arrival order and native event time. Revisions
and missing chunks remain inspectable. A turn or tool result is not automatically
an inference request. Transport credentials/credential files are excluded; user
content remains sensitive and requires the private content policy.

`inference_calls` MUST preserve the production Unity Gateway 18-column core:

| Type | Columns |
|---|---|
| TIMESTAMP | event_time |
| STRING | request_id, invocation_id, request, response, destination_type, destination_name, destination_model, requester, schema_version, url, api_type |
| MAP<STRING,STRING> | request_tags |
| INT | status_code |
| DOUBLE | sampling_fraction |
| BIGINT | latency_ms, time_to_first_byte_ms |
| ARRAY<STRING> | logging_error_codes |

Add namespaced erg record/revision, machine/enrollment/installation, tool/session,
parentage, observed repo/folder context, provider/account evidence, token/cache/
reasoning buckets, usage provenance, capture time and retention fields. Preserve
Gateway `schema_version` separately from envelope/parser/projection versions.
Unknown native HTTP fields remain NULL. Transcript text MUST NOT be fabricated
into observed request/response wire payloads or Gateway-issued IDs.

Canonicalization reconciles only exact, uniquely supported call identities.
Similar timestamps, models or token totals are insufficient. Keep ambiguous
source overlap and payer/charge uncertainty visible. Allocate each canonical call
once using the same temporal project policy as local reporting.

### Host metric records

This record shape is accepted. The rest of this contract keeps its current
status. No sender produces `host_metric` today. Local delivery still excludes
`kind='metric'` observations, and building the sender is a later slice. The
shape is the local `metric` observation, unchanged and with nothing added.

A `host_metric` record carries one canonical host sample. Its `payload_json`
holds these fields and no others:

| Field | Type | Required | Rule |
|---|---|---|---|
| `record_id` | 64 lowercase hex | yes | Local observation `event_id`: SHA-256 of `[1, machine, "metric", uid]` compact JSON. |
| `record_revision` | positive int64 | yes | Local observation sequence of this snapshot. |
| `record_kind` | enum string | yes | Exactly `host_metric`. |
| `schema_version` | integer | yes | Exactly 1. |
| `machine` | opaque string | yes | The existing persisted machine identity that other record kinds already carry. |
| `uid` | string | yes | `src:m:ts:iv`, with each part exactly as in this record. |
| `src` | enum string | yes | `istat`, `endpointcsv` or `sampler`. |
| `m` | enum string | yes | A metric name from the table below. |
| `ts` | positive int64 | yes | Sample time in Unix seconds, UTC, as the source reports it. |
| `iv` | positive integer | yes | Sample interval in seconds: 30 for `sampler`, 300 for `endpointcsv`, and the iStat tier interval for `istat`. |
| `v` | finite number | yes | Sample value, an average over `iv`, in the metric's unit. |
| `pk` | finite number or null | yes, nullable | Peak over `iv` in the same unit. It is null when the source reports no peak. |
| `content_hash` | 64 lowercase hex | yes | SHA-256 of `{uid, ts, src, m, iv, v, pk}` as compact JSON with sorted keys. This is the local observation `content_hash`. |

| Unit | Metric names (`src`) |
|---|---|
| percent 0-100 | `mem_pct` (istat, endpointcsv, sampler; the istat value is computed as 100 times used over total); `cpu` (endpointcsv, sampler); `cpu_user`, `cpu_sys`, `mem_pressure`, `therm`, `disk_used_pct`, `container_cpu_match`, `container_cpu_other` (endpointcsv; `mem_pressure` comes from `am_pressure_pct`); `battery_pct` (istat; from the iStat `percentage` column) |
| MB | `mem_mb` (endpointcsv, sampler); `mem_compressed_mb`, `swap_mb` (endpointcsv); `mem_demand_mb`, `container_vm_mb` (endpointcsv) |
| KB/s | `disk_r`, `disk_w`, `net_up`, `net_down` (sampler) |
| passed through as reported by iStat; unit not verified | `cpu`, `cpu_user`, `cpu_sys`, `mem_pressure`, `mem_mb`, `mem_compressed_mb`, `swap_mb`, `gpu`, `gpu_mem`, `disk_r`, `disk_w`, `net_up`, `net_down`, `temp_max` (the hottest sensor, chosen by a heuristic value range), `fan_rpm` (all `istat`); the collector applies no unit conversion to these values |
| events per second | `decompress_per_s`, `swapout_per_s`, `swapin_per_s` (endpointcsv; from cumulative counters) |
| unitless | `load1` (all sources); `load_norm`, `comp_ratio`, `pressure_level`, `containers` (endpointcsv); `active` (sampler; 1 when idle under 120 seconds, else 0) |

Any other `src` or `m` value is a schema error (400). Adding a name needs a
contract change.

Identity and replay follow the envelope rules. The receiver normalizes the
payload and recomputes `record_id` and `content_hash`. A mismatch is a schema
error. An identical local snapshot never gets a new revision. A changed `v` or
`pk` for the same `src`/`m`/`ts`/`iv` gets a new revision that replaces the
older one. Overlapping iStat tiers are distinct records because `iv` is part
of the identity. Samples of one metric from different sources are also
distinct records. Choosing a source is a reporting rule, not deduplication.
Until a canonical host-metric projection is specified, a materialized
`host_metric` record MAY receive a policy-versioned `not_applicable` disposition.

Privacy: only the fields above leave the device. Records MUST NOT carry process
or application names, paths, hostnames, interface or sensor keys, serials, or
the raw sampler counters. The `machine` value is the only machine identity.
Local `note` observations, including the top-apps text, are not host metrics
and are not delivered under this kind.

Unknown values stay absent. When the source has no value, or reports the `-1`
sentinel, or a cumulative counter resets, no record is produced. A null `pk`
means the peak is unknown. A sender MUST NOT substitute zero or `v` for an
unknown value. Consumers MAY use `pk`, or `v` when `pk` is null, to compute a
maximum, but MUST NOT store that result as `pk`.

Size: `host_metric` size follows this contract's existing size bounds and
the 413 row, like every other record kind.

### Administration and reporting

`GET /v1/config` returns an enrollment-authorized snapshot with `config_revision`,
projects, aliases, applicable temporal bindings, pricing/retention policy versions
and an ETag. Devices cache it durably for offline use. It exposes no corpus bodies
or other enrollments' private session assignments.

Central tables MUST retain stable project keys and aliases; typed repo/folder/
agent-project/session selectors; effective UTC intervals; explicit priority;
integer-millionth split weights; unassigned remainder; policy/evidence provenance;
and immutable revisions/tombstones. Equal-priority conflicts remain unresolved.
Preserve imported local keys through aliases. Renames never rewrite historical
captured context. Central master metadata and device observations/proposals are
separate authorities; log ingestion cannot mutate permissions or master projects.

An authenticated administration write path MUST be separate from read-only SQL
and collector log submission. Mutations carry `mutation_id`, `base_revision`,
actor/reason and typed operation; exact retries are idempotent, stale bases conflict.
Account/subscription/quota/charge evidence remains separate from estimated value.
Desired/effective permission audits do not enforce permissions: Unity Catalog,
Entra and infrastructure configuration do. Publishers retain policy and source
watermarks for atomic versioned rollups shared across local/central views.

## Precedence and Compatibility

PRD scope and CONTRACT-004 allocation rules govern. Existing CONTRACT-001 metadata
SQL delivery remains a separate prototype; it does not implement this full-content
wire protocol. Additive schema changes need negotiated support; breaking identity,
authorization, digest or receipt semantics require a new protocol version.

Capture, projection, upload and publication capacity MUST target at least 10x
representative record/byte arrival rates, including bursts, large events, revisions
and outage recovery. Measure active work and return to idle separately. Catch-up
may use up to a core; low-rate use must fall with demand. No fixed polling delay
may cap productive queued work below the capacity target. Failed/retry-blocked
queues back off without spinning. Do not game the ratio by filtering raw traces.

## Error Semantics

| Condition | HTTP / outcome | Recovery |
|---|---|---|
| Bad JSON, digest or schema | 400 / no acknowledgement | Preserve local item; diagnose without body logging. |
| Expired credential | 401 | Renew; retry same bytes. |
| Wrong/revoked enrollment or scope | 403 | Stop submissions; preserve local backlog. |
| Reused identity with conflicting digest, stale admin base | 409 | Quarantine conflicting revision; expose gap; no cursor advance. |
| Size bound exceeded | 413 | Lossless chunking within advertised bounds; otherwise retain locally and report unsupported size. |
| Rate limit | 429 + Retry-After | Bounded exponential backoff with jitter. |
| Network loss or 5xx | ambiguous / pending | Retry identical batch; durable deduplication resolves uncertainty. |
| Accepted but not materialized/projected | 202 / separate lag | Reconcile receipts; no fabricated completeness. |

A poison record MUST NOT disappear or indefinitely block unrelated deliveries;
accepted sets may be non-contiguous, but completeness cursors cannot cross the gap.
Operational errors MUST NOT include bodies, credentials or arbitrary SQL payloads.

## Examples

```json
{"protocol_version":1,"batch_id":"123e4567-e89b-42d3-a456-426614174000","enrollment_id":"enrollment-a","installation_id":"install-a","destination_generation":"pilot-1","items":[{"delivery_seq":1,"record_id":"event-a","record_revision":1,"record_kind":"session_event","record_sha256":"<sha256-of-payload-json-utf8>","payload_json":"{\"record_id\":\"event-a\",\"record_revision\":1,\"record_kind\":\"session_event\",\"tool\":\"pi\",\"session\":\"native-session\",\"source_seq\":1,\"body\":{\"type\":\"message\",\"message\":{\"role\":\"user\",\"content\":\"Hello\"}}}"}]}
```

A valid `host_metric` item; an otherwise identical item with `"pk":0`, or with
`v` omitted for an unknown sample, is invalid:

```json
{"delivery_seq":2,"record_id":"<sha256-of-observation-key>","record_revision":7,"record_kind":"host_metric","record_sha256":"<sha256-of-payload-json-utf8>","payload_json":"{\"record_id\":\"<sha256-of-observation-key>\",\"record_revision\":7,\"record_kind\":\"host_metric\",\"schema_version\":1,\"machine\":\"machine-a\",\"uid\":\"istat:cpu:1767225600:60\",\"src\":\"istat\",\"m\":\"cpu\",\"ts\":1767225600,\"iv\":60,\"v\":12.5,\"pk\":null,\"content_hash\":\"<sha256-of-observation-payload>\"}"}
```

The example uses digest placeholders; an executable fixture MUST compute actual
hashes. Contract tests MUST cover duplicate/lost acknowledgements, corruption,
revision conflicts, chunk loss/reordering, generation changes, revoked devices,
missed notifications, no cross-enrollment reads, secret exclusion, expiry replay,
project conflict conservation and at least 10x measured recovery capacity.

## Self-hosted profile (proposed)

Where the two differ for this profile, this profile wins; the Databricks rules do not
change. The profile applies when the delivery destination is `erg hub`, designed in
[TD-002](../technical-designs/TD-002-self-hosted-server.md).

### Sender positions and generations

The sender keeps two positions that never stand in for each other:

| Position | Meaning | Gaps |
|---|---|---|
| `observed_through` | Last local observation looked at, including skipped ones | Normal |
| `delivered_through` | Last `delivery_seq` acknowledged in this generation | Never |

**Resync** is the one recovery path. The hub issues a new, higher generation number; the
sender drops its pending batch, resets both positions and resends what it holds since
joining. A change to the field list also triggers it, because reduced content then differs
at the same revision. The hub keeps, per record, the highest pair of generation and
revision, so an older copy never replaces a newer one. If a second resync is demanded
within 24 hours, the sender stops and reports it.

### Record identity

The sender verifies the local observation identity, then reduces the payload and
normalizes it with the hub enrollment's random UUIDv4 computer ID. The resulting
`event_id` and hash are the wire `record_id` and `content_hash`. The hub repeats
normalization and verifies both. The hub identity is stable across retries, resync,
and rejoining the same computer. It is independent of the local machine ID. An
operator can assign a separate display label.

Call UIDs use the collector prefix (`c:` or `x:`) and a lower-case UUID or
`sha256:` followed by 64 lower-case hex digits. The sender hashes any other
native call ID with SHA-256 before transmission. Job IDs use the same opaque form
without a collector prefix. Dispatcher hashes any other job ID before sending and uses the same result
for the job and all its reviews. The receiver refuses work IDs outside the opaque form. Session UIDs remain `tool:session`.

Two computers holding the same conversation produce two records but one call. The existing
winner rule counts it once by agent and call ID, with the scorecard copy
preference in rule 6.

### Fields and shapes

**Record fields.**

| Record | Fields |
|---|---|
| Call (`llm`) | `uid ts tool session model kind fresh_in cache_read cache_write out reasoning cache_write_5m cache_write_1h usage_kind` |
| Session | `uid ts last_ts tool session kind parent_session usage_status` |

**Session ID shapes.**

| Agent | Session ID must fully match |
|---|---|
| `claude` | a lower-case UUID, or a subagent ID `[0-9a-f]{16,40}` |
| `codex` | a lower-case UUID |

**Model names.** Usage senders and the work store keep only public model names
and aliases listed in the bundled erg rate catalog, plus `codex-auto-review`.
A name can contain ASCII letters, digits, dots, dashes and a colon used for one
optional provider prefix from `anthropic`, `openai`, `google`, `openrouter`,
`deepseek`, `xai`, and `qwen`. Recognized prefixes are removed. Everything
else is represented by `other`, which is unpriced. Usage receivers accept only
these canonical names and treat an absent model as `other`. Scorecards count `other_model_calls` and `other_model_jobs`.

### Work, review and scorecard rules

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
   one makes the call ambiguous and no job gets it. For one call identity seen in
   different sessions, prefer copies in directly listed sessions. If none is directly
   listed, consider copies linked through an ancestor. Ignore unlinked copies. If
   these preferred copies span different sessions and have more than one candidate
   job, count one ambiguous call in each period touched by those candidates. Otherwise
   use the existing winner order among the preferred copies.
7. **Unknown is never zero.** Missing or null main token fields keep the call but add it to
   `unknown_token_calls` and `unpriced_calls`. Token totals are null when any call has
   unknown tokens or when the row has no calls. The
   `cost_*` columns are null if any call is unpriced or any job has no usage; the
   `known_cost_*` columns still show the priced part, and are null when nothing is priced.

### Wire reference

| Route | Role | Success |
|---|---|---|
| `POST /v1/batches` | send | 202 with the CONTRACT-006 receipt |
| `GET /v1/delivery/status` | send | 200 with this computer's generation and `delivered_through` |
| `POST /v1/resync`, body `{}` | send | 200 with `{"destination_generation":"7"}` |
| `POST /v1/work` | dispatcher | 200 with `{"stored":1,"unchanged":0,"older":0}` |
| `GET /v1/scorecard?from=&to=` | dispatcher | 200 with the scorecard result, defined in [TD-002](../technical-designs/TD-002-self-hosted-server.md#result) |
| `GET /healthz` | none | 200 with `{"status":"ok"}`, nothing else |

**Request framing.** Every POST needs exactly one decimal `Content-Length` and
`Content-Type: application/json`. Any `Transfer-Encoding`, including `chunked`, and any
`Content-Encoding` other than `identity` is refused and the connection closed. Batches are
at most 2 MiB and 500 items; work requests are at most 1 MiB and 500 records.

**Headers.** `Authorization: Bearer TOKEN` on every route but `/healthz`. Batches also need
`X-Erg-Batch-SHA256`, `X-Erg-Sent-At` (UTC seconds) and `X-Erg-Version`.

**Batch.** The CONTRACT-006 v1 envelope with these limits:

- `enrollment_id` and `installation_id` are assigned random lower-case UUIDv4 values.
  The installation ID identifies the computer within the hub. Its operator-assigned label
  stays separate from both IDs.
  `destination_generation` is a decimal string. All three must match the token.
- `delivery_seq` starts at 1 in each generation and rises by one with no gap inside or
  between batches. `record_revision` is the local observation's sequence number.
- Every item carries `payload_json`. Split records (`chunk_*` fields) are refused; a usage
  record is far below the size that needs them.
- `record_kind` is `usage_evidence`. The payload has exactly `record_id`,
  `record_revision`, `record_kind` and `body`. The body has exactly `schema_version` (1),
  `machine`, `kind` (`llm` or `session`), `ts`, `payload` (the record fields above) and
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
| 422 `unsupported_record` | Record kind, field or ID shape not in the fields and shapes above, or split record | Keep batch, retry hourly |
| 409 `conflict` | Same batch ID, or same generation and revision, with different content | Stop |
| 503 `unavailable` | Busy, disk low or disk full | Back off, at most 5 minutes |

Work requests use steps 1 to 3 without the batch parts, then the work, review and
scorecard rules above. Their error statuses are 400, 401, 403, 409 `conflict`,
411, 413 `too_large`, and 503.

**Work record limits.** `job_id` must match the opaque form in Record identity. `agent`
is either `claude` or `codex`. `model` follows the model-name rule in Fields and shapes.
`revision` and `round` are whole numbers from 1. A job lists at most 64 different
sessions, each passing its agent's shape. Unknown or missing fields are refused.

**Exception to CONTRACT-006.** Its rule that one bad record must not block others does not
apply here. A 422 stops that computer until the hub is upgraded or the sender resyncs under
a changed field list; the local ledger keeps everything and status shows the reason.

## Non-Normative Notes

The selected path is an Azure Function broker with an immutable private Blob spool,
then one finite Databricks bundle job scanning the spool, forwarding with Zerobus
JSON REST, verifying materialization, canonicalizing and publishing receipts. It
starts PAUSED and admits at most one concurrent run. Infrastructure owns platform
resources; erg owns broker/processor code, table/view DDL and bundle jobs. Do not
create the same jobs/tables in Terraform. A native processor identity uses scoped
server-only credentials; absent/unqualified credentials fail closed. No implicit
notebook OAuth is assumed. A fallback requires reporting a measured incompatibility
and an explicit decision; Auto Loader is not silently substituted. Authentication,
private-storage routing, size and replay qualification remain production gates.
No Databricks SDK, OTLP encoder or sidecar is required on the Mac.


### Terminal receipt discovery index

The processor MAY cache batch IDs and original batch digests only after a private
control receipt explicitly records `items_staged=true`. Acceptance, observed high
water and a partial Zerobus landing MUST NOT enter this index. Completed immutable
batch directories can then be skipped before opening their markers or bodies.
The receiver's immutable batch-ID binding remains authoritative. Index corruption
or digest conflicts fail closed. No receipt or trace is deleted. Rebuilding the
index reads at most 50,000 private control receipts with at most 16 concurrent
reads; the cache is limited to 16 MiB and requires sharding beyond that pilot
limit. Index writes use the existing atomic private-control publication.

Discovery and processing have distinct time budgets, so returning a discovered
candidate after a slow scan MUST NOT result in a successful zero-work run. The
existing finite job timeout, single concurrency, UNPAUSED authorized enrollment,
original signed batch receipts and contiguous materialization acknowledgements
remain in force. The index changes discovery cost, not receipt meaning.


### Generated LDP migration and receipt authority

The canonicalization graph MUST be compiled from versioned UMF documents with
`tablespec.ldp.generate_ldp_project` and the typed `tablespec.pipeline:0.2.0`
extension. The compiler, UMF core, transform closure, stage schemas and emitted
files MUST be pinned by version and digest. Handwritten pipeline graphs and
unsupported UMF namespace aliases are not alternative compiler paths.

The source producer remains the enrolled collector through immutable acceptance
and the qualified Zerobus landing table. A serialized staging task may append
exact, visibility-verified wire rows into an owned Delta append source declared
by UMF. Admission MUST reject enrollment, installation or generation mismatches
before writing that dedicated source. The generated raw reader selects the full
declared scope; rows outside that selector are not admitted revision events.
Acceptance or raw visibility MUST NOT publish materialized/projected
progress. The source's initial admission boundary MUST name the completed legacy
prefix and pinned raw snapshot. Staging MUST omit deliveries already covered by
that completed prefix. A migrated production publisher MUST require the existing
scoped receipt at or above the declared boundary; missing state MUST NOT be
replaced with a zero cursor. Admission MUST preserve every pending chunk and never
skip an unmaterialized sequence. Already completed legacy revisions remain in
the existing canonical tables. New generated facts MUST be checked against that
immutable legacy history before publication, including same-key/different-hash
and same-sequence/different-wire-byte conflicts.

The generated archive retains every post-boundary immutable revision and durable
conflict event. Latest heads are a separate derivative. The coordinator MUST pin
all declared dependencies, prove conflict-free readiness and contiguous progress,
and copy only proven complete facts/items into the existing canonical Delta
interfaces. Reporting consumers retain their current tables, snapshot admission,
shared payload interpretation and project allocation rules.

The operator approved explicit serialized-job authority on 2026-10-29. Erg MUST
opt in through TableSpec's `allow_serialized_job_execution` publication policy;
this approval does not change TableSpec's fenced-writer default. Publication
MUST verify the actual job/run/task, code and complete job-definition pins, sole
active run, concurrency one and queue disabled from fresh backend facts. It MUST
retain the hashed observation and recheck immediately before receipt writes.
A changed definition, competing run, failed API call, expired evidence or any
unresolved scoped conflict MUST prevent publication. Serialized exclusive
execution MUST NOT be described as a distributed fenced lease. Receipt cursors
remain monotonic and independently scoped; a newer ready flow cannot jump a gap.

Cutover MUST stop and drain the old canonical writer before enabling the new
one. Initial qualification uses separate synthetic tables/checkpoints/control
paths. Rollback restores the saved old job definition and immutable archive only
after the new writer has stopped, preserving durable canonical writes and last
published cursors. No source body, receipt history, data grant or retention policy is
deleted or broadened by this migration. The existing processor may receive
`CAN_VIEW` on its own job to evaluate the approved authority; that metadata-only
permission does not authorize job edits or broaden Unity Catalog access.
