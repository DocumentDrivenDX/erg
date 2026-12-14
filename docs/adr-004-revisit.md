# Reopening ADR-004: Self-Hosted Erg Hub Storage

Load run 5 failed ADR-004's 100 calls/s SQLite gate. This note summarizes what the hub stores, why SQLite WAL broke, **ClickHouse (A)** and **Niflheim (B)** as lead options, batched SQLite and PostgreSQL as fallbacks, and a 10-minute spike plan on `forseti`.

## 1. What the Hub Stores and Its Write Pattern

The hub (`erg/hub_calls.py`, `erg/hub_store.py`, `TD-002` §9) holds two size classes:

- **Bulk usage (>99% of bytes):** `calls` (one row per `(call_key, computer)` copy: 32-byte SHA-256 key, 32-byte hash, `(generation, revision)`, `session`, `ts`, `model`, 7 token counts, `apart` flag; 3 indexes), `sessions`, `session_copies`, materialized `session_totals`, `models`, `review_prices`, `review_models`, and permanent 32-byte `closed_calls` tombstones.
- **Small control/work state (<1% of bytes):** `computers`, `receipts`, `hub_jobs` (~20k JSON rows), `hub_reviews`, `hub_job_sessions`, `closed_jobs`, `closed_ambiguous`, `late_calls`, and `hub_closing`. Tokens and monotonic generations stay separate in `access.db`.

**Writes and size.** Normal load is <1 call/s (~10k–100k/day from ~8 hosts); the 100 calls/s gate simulates a resend (8×500-call + 2×50-call senders ≈ 0.56 batches/s) plus 10 Dispatcher job+review pairs/min. Each call does 2–3 point lookups, 1 `calls` insert/update (2–3 index writes), a `session_totals` upsert per touched `(session, model, price_group)`, and per-batch cursor/receipt writes. Stored size is **~172 bytes/call** (**1.53 GB** for 9M calls + 20k jobs) plus ~50-byte tombstones (~0.5–1.8 GB/year).

**Readers, durability, and backup.** Only the owner (SSH CLI) and Dispatcher read: one 5,000-job `GET /v1/scorecard` every 10 s (p95 < 2 s) on a consistent snapshot, plus daily closing (`close_expired`, deleting ≥30k calls >90 days old in atomic connected groups). Durability requires all-or-nothing batch commits before HTTP 202, exact 409 conflict/sequence rejection, immutable-field/settled-job checks on `/v1/work`, and atomic closing. Daily online backups keep 7 token-free copies; restore disables closing and bumps generations so senders resync.

## 2. Why SQLite WAL Failed in Load Run 5

In load run 5 (`report.json`, 9M calls / 20k jobs, 1.53 GB seed growing to 1.55 GB, `CPUQuota=50%`, `MemoryMax=512 MB`, `MemorySwapMax=0`), the hub was OOM-killed (`hub_exit: -9`) at **979.7 s** of 1,800 s at **512.4 MB** cgroup peak (**429.0 MB** `VmHWM`), acknowledging **76,100** of **80,200** offered calls (**77.7 calls/s**) with **8,907** batch 503s, **38** work 503s, **15** scorecard failures, and neither closing nor backup finishing; pre-kill latencies were **4.47 s** for batches (limit 5 s), **1.37 s** for work (limit 2 s), and **3.63 s** for scorecards (limit 2 s). Random 32-byte SHA-256 keys in `calls_by_key` dirtied scattered 4 KB B-tree pages across 1.55 GB, writing **33.3 KB/call** (**2.54 GB** pre-backup for 76,100 calls, ~194× raw row size). Under half a core, background `PASSIVE` checkpoints fell behind while 3.63 s scorecards every 10 s—and daily closing at 630 s—pinned WAL frames; `close_expired` checked the **256 MiB** WAL cap only once before looping over group deletes, pushing WAL to **461.1 MB**, triggering sustained 503s, and exhausting 512 MB across caches, WAL-index buffers, and closing state.

## 3. Candidate Storage Designs

### Lead Candidate A: ClickHouse

Put `calls` in monthly-partitioned `ReplacingMergeTree(ver)` ordered by `(session, key, computer)` using HTTP `async_insert=1, wait_for_async_insert=1`, and compute scorecards via `calls FINAL` (dropping `session_totals`). Because ClickHouse lacks multi-table ACID transactions, synchronous unique-key conflict checks, and cheap row updates/deletes, keep the tiny transactional tables (<20 MB: `computers`, `receipts`, `hub_jobs`, `hub_reviews`, `closed_jobs`, `closed_calls`) in a small local SQLite file (or relax atomicity with idempotent replay).

- **Headroom, RAM & disk:** >100× write headroom (10k–100k rows/s sequential parts) and ~250–450 MB compressed disk for 9M calls (3–5× smaller), **but RAM clashes with 512 MB** (2 GB floor, 8 GB recommended; needs an existing shared ClickHouse server or a ≥2 GB cap).
- **Reads, backup & install:** Fast columnar scans for 5,000-session scorecards (`FINAL` adds CPU/RAM; winner ranking runs in SQL/Python); work point reads and 40k-row deletes fit poorly without the SQLite sidecar. Online `BACKUP`/`RESTORE` is fast; single-user install/tuning is heavy unless reusing an existing server; HTTP keeps `erg` **zero-dependency** (ADR-003 intact).
- **Risk & 5-min spike:** OOM under tight RAM and cross-store crash recovery. Spike: seed 9M calls in a capped container, drive 100+ calls/s HTTP batches + 5,000-job `FINAL` scorecards + 40k-row delete + `BACKUP`, checking RSS, latencies, disk writes, and part count.

### Lead Candidate B: Building the Hub on Niflheim

Checked directly in the local Niflheim repo (`README.md`, `v1-capability-matrix.md`, `self-hosting.md`, `transaction-semantics.md`, `SD-036`, `SD-040`, `CONTRACT-014`).

Niflheim ships one Rust binary (`niflheim serve`) with sequential NVMe WAL, cold S3/filesystem Delta Lake tables, inline versioned dedup/upserts (`SD-040`), single-column indexes, Delta PITR (`SD-036`), pgwire SQL (DataFusion), Kafka, and HTTP durable ingest (`CONTRACT-014`). **Gaps for the hub:** (1) SQLite control planes were removed—Niflheim **requires external PostgreSQL plus durable S3/Garage/MinIO** (or replicated FS); (2) Delta commits are atomic **only per table** (no cross-table snapshot; reading uncommitted writes fails with `0A000`) and visibility is **eventual** (1 h default SLO; small WAL waits on a file-size floor; `niflheim_sync()` adds ~100–200 ms without cross-table atomicity); (3) `CONTRACT-014` HTTP is single-event with an external schema, KV lookup (`API-006`) is post-V1, and pgwire needs a Postgres Python driver (breaking ADR-003).

- **Headroom, ops, risk & 5-min spike:** >10×–100× WAL headroom and full PITR, but self-hosting targets **4–8 GiB RAM** and 2–4 CPU across 3 services—far too heavy for a single-user box and still needing Postgres for atomic receipts/work/closing. Spike (only on an existing cluster; no prebuilt binary on `forseti`): stream 100 calls/s over pgwire and measure RSS, `niflheim_sync()` lag, and 5,000-session scorecard latency on 9M rows.

### Fallbacks

**SQLite with batching/group commit and one writer queue.** Keeps zero install cost, zero deps, single-file backup, and full ACID. Using `synchronous=NORMAL` (crash-safe in WAL), coalescing batches in one writer queue, checking the WAL cap before *each* `close_expired` group commit, bounding reader caches, and time-prefixing `calls` keys directly targets run 5. Risk is narrow headroom at 9M+ rows on 0.5 CPU; a 5-min spike on the existing seed tests WAL <128 MiB and `VmHWM` <350 MB at 100 calls/s.

**PostgreSQL (local or on `eldir`).** ADR-004 already measured PostgreSQL 18.7 at **1,483–1,667 calls/s**, **2.5–3.2 KB/call** disk writes in 500-call batches (**10× lower write amplification** than SQLite), 1.08 s batch p99, and 0.77 s scorecard p95 at 250 calls/s. Keeps full multi-table ACID, point reads, atomic closing, and `pg_basebackup`/`pg_dump` without WAL reader-pinning; tradeoffs are running Postgres (easy on `eldir`), ~256–512 MB RAM, and a Postgres driver outside ADR-003's core wheel (or `psql`). A 5-min spike replays the 9M-row gate on `eldir` or a 512 MB container.

## 4. Recommendation and 10-Minute Spike Plan

**A (ClickHouse) vs B (Niflheim):** **Choose ClickHouse (A) over Niflheim (B).** Niflheim requires PostgreSQL + S3/Garage + a 4–8 GiB node yet lacks cross-table atomicity and immediate visibility; running PostgreSQL directly is strictly simpler and fully ACID. ClickHouse is one familiar server, needs zero Python deps (HTTP), shrinks 9M calls to ~300 MB, and ends random-page write amplification.

**Recommendation:** Spike **ClickHouse hybrid** (`ReplacingMergeTree` for `calls` + tiny <20 MB SQLite for ACID receipts/work/closing) first, provided the owner accepts an existing shared ClickHouse server or a ≥2 GB hub RAM cap. If strict 512 MB single-box simplicity stands, prefer **PostgreSQL on `eldir`** or the **SQLite group-commit/checkpoint fix**.

### 10-Minute Spike Plan on `forseti` (≤10 min total)

`forseti` has `docker`/`podman`, no local `clickhouse`, and no prebuilt `niflheim` binary.

1. **Min 0–3 (A setup):** Start `clickhouse-server` in a container at `0.5 CPU` and **2 GB RAM** (also check whether 512 MB boots as a yes/no check), system logs off. Create monthly-partitioned `calls` (`ReplacingMergeTree(ver)`, `ORDER BY (session, key, computer)`) and bulk-load 9M calls + 20k jobs in SQLite metadata.
2. **Min 3–8 (A 5-min load):** Drive 100 calls/s over stdlib HTTP (`async_insert=1, wait_for_async_insert=1`; 8×500 + 2×50 senders), 5,000-job `FINAL` scorecards every 10 s, one 40k-row delete, and one `BACKUP TABLE`. Measure throughput, latencies, RSS, disk bytes/call, parts, and totals.
3. **Min 8–10 (B gate):** Skip building Niflheim + Postgres/Garage on `forseti` (>10 min; already fails single-box/ACID/RAM fit); test B only if an existing shared Niflheim endpoint is supplied (2 min for schema + `niflheim_sync()`).

### Pass Bar (Candidate A)

Pass and reopen ADR-004 for ClickHouse hybrid only if **all** hold across the 5-minute load:
- **Throughput & accuracy:** ≥100 calls/s, 0 unaccepted batches, exact scorecard totals (including after mid-batch kill + retry).
- **Latency (2× margin):** batch p99 **< 2.5 s** (gate 5 s), scorecard p95 **< 1.0 s** (gate 2 s), work p95 **< 0.5 s**.
- **Resources & ops:** Combined RSS **< 1.5 GB** on 2 GB cap (or **< 450 MB** on 512 MB), disk writes **< 5 KB/call**, bounded parts (no "too many parts" errors), and 40k-row delete + online `BACKUP` finish within 5 minutes without stalling writes.
