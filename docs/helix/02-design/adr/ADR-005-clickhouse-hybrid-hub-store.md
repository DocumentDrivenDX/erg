---
ddx:
  id: erg.adr.005
  status: accepted
  links: [prd, erg.architecture, erg.central-delivery, erg.adr.003, erg.adr.004]
---
# ADR-005: ClickHouse hybrid store for the self-hosted erg hub

## Context

[ADR-004](ADR-004-self-hosted-store.md) chose a single SQLite file (`hub.db`) under half a core
and 512 MB for the self-hosted `erg hub` ([TD-002](../technical-designs/TD-002-self-hosted-server.md))
and required passing a 30-minute, 100 calls/s release gate over 9 million calls and 20,000 jobs
before real data. Load run 5 failed that gate, reopening the storage decision.
[docs/adr-004-revisit.md](../../../adr-004-revisit.md) evaluated ClickHouse, Niflheim, batched
SQLite, and PostgreSQL, and ran a 5-minute ClickHouse hybrid spike on `forseti`.

## Decision

Accepted by the owner on 2026-12-14 (item 103), superseding ADR-004's SQLite-only engine and
512 MB memory cap:

1. **Use a ClickHouse hybrid store** behind a small storage interface:
   - **ClickHouse (`ReplacingMergeTree(ver)`)** stores the high-volume `calls` table, partitioned
     by UTC month (`PARTITION BY toYYYYMM(toDateTime(if(ts < 4294967295, ts, 4294967295), 'UTC'))`),
     ordered by `(session, call_key, computer)`, with an `is_deleted UInt8` tombstone column
     and a strictly monotonic `ver UInt64` write sequence allocated by `meta.db`
     (`hub_state.next_ver`, keeping the full SQLite `[1, 2^63 - 1]` range for `generation` and
     `revision` and allowing peer `apart` updates without mutating versions). Moving a call across
     sessions or UTC months writes a retry-safe `is_deleted = 1` tombstone at the old
     `(session, month)` alongside the live `is_deleted = 0` row (`tomb_ver < live_ver`) in the same
     `RowBinary` `async_insert` batch (`async_insert=1`, `wait_for_async_insert=1`), avoiding
     `DELETE` mutations and preserving `ORDER BY (session, call_key, computer)` so 5,000-job
     scorecards prune via the primary index instead of scanning all 9M calls under
     `ORDER BY (call_key, computer)`. Every `calls FINAL` read pins
     `do_not_merge_across_partitions_select_final=1` so same-session cross-month moves cannot let
     cross-partition `FINAL` suppress live rows or hide stale copies.
   - **Tiny local SQLite (`meta.db`, `META_LAYOUT = 4`, <20 MB)** stores the low-volume
     transactional state: `computers`, `receipts`, `pending_batches` (keyed per `computer`,
     storing at most one authenticated compressed batch payload `<= MAX_BATCH + 1` = 2 MiB + 1 B,
     compressed `undo` snapshot `<= 256 KiB + 1 B`, persisted write `query_ids` (`<= 64`),
     compressed `attempted` locations `<= 256 KiB + 1 B`, and `last_error`), `hub_state`, `hub_jobs`,
     `hub_reviews`, `hub_job_sessions`, `sessions`, `session_copies`, `models`, `review_prices`
     (bound to each call's `content_hash`), `review_models`, `closed_calls`, `closed_jobs`,
     `closed_ambiguous`, `late_calls`, and `hub_closing`. `access.db` stays separate and unchanged.
   - **Drop `session_totals`.** Scorecards aggregate linked sessions directly from `calls FINAL`
     (`WHERE ... AND is_deleted = 0` with `do_not_merge_across_partitions_select_final=1`) in
     ClickHouse, eliminating transactional rollup churn and price-tier regrouping.
2. **Store binary 32-byte hashes (`FixedString(32)`)** for `call_key` and `content_hash` and
   stream inserts in ClickHouse `RowBinary` over stdlib `http.client`. This preserves
   [ADR-003](ADR-003-local-quality-contract.md)'s zero third-party Python runtime dependencies
   while cutting raw hash bytes in half to keep pre-backup disk writes below **5 KB/call**.
3. **Raise the combined hub memory cap to 1.5 GB (`1536M`)** (`1350M` for ClickHouse + `186M` for
   `erg-hub`), retaining `CPUQuota=50%` so the co-located host service stays undisturbed.
4. **Run ClickHouse on a single box as a digest-pinned unprivileged container** managed by a user
   systemd unit (Podman Quadlet preferred, Docker user unit fallback), bound strictly to loopback
   (`127.0.0.1:18123`). An existing OS-packaged ClickHouse remains an opt-in operator escape hatch
   via `--clickhouse-url`.
5. **Keep ADR-004's wire contract, Databricks separation, and release-gate latency/exactness
   bars**, updating only the memory ceiling (1.5 GB combined) and disk-write ceiling (<5 KB/call).

## Evidence

### Load run 5 failure (SQLite WAL, 9M calls / 20k jobs, 0.5 CPU, 512 MB)

Run 5 (`report.json`, 1.53 GB seed growing to 1.55 GB live) was OOM-killed (`hub_exit: -9`) at
**979.7 s** of 1,800 s at **512.4 MB** cgroup peak (**429.0 MB** `VmHWM`). It accepted only
**76,100** of **80,200** offered calls (**77.7 calls/s**) with **8,907** batch `503`s, **38** work
`503`s, **15** scorecard failures, and neither closing nor backup completing. Pre-kill latencies
were **4.47 s** (batch p99, limit 5 s), **1.37 s** (work p95, limit 2 s), and **3.63 s**
(scorecard p95, limit 2 s). Random 32-byte SHA-256 keys in `calls_by_key` dirtied scattered 4 KB
B-tree pages across 1.55 GB, writing **33.3 KB/call** (2.54 GB pre-backup, ~194× raw row size).
Scorecard snapshots and an unthrottled closing loop pinned WAL frames past the 256 MiB cap to
**461.1 MB**, causing sustained 503 refusals and OOM.

### ClickHouse hybrid spike (`docs/adr-004-revisit.md`, `scripts/spike-hub-clickhouse.py`)

Ran `clickhouse/clickhouse-server:24.8` (`0.5 CPU`, `2 GB` cap, system log tables disabled) on a
quiet `forseti` (`iowait=0.04%` over 60 s, `load=0.42`) over 9,000,000 synthetic calls and 20,000
SQLite jobs for 5 minutes (338.1 s wall time total):

| Metric | ADR-004 / Spike bar | SQLite run 5 | ClickHouse hybrid spike |
|---|---:|---:|---:|
| Sustained calls accepted | 100 calls/s, 0 lost | 77.7 calls/s (8,907 503s) | **30,000 / 30,000** (99.55 calls/s over 301.34 s; 0 failures) |
| Batch latency (p99) | < 5 s (spike < 2.5 s) | 4.47 s (before kill) | **0.165 s** (p50 5.6 ms, max 0.393 s) |
| 5k-job scorecard (p95) | < 2 s (spike < 1.0 s) | 3.63 s (15 failed) | **0.214 s** (`FINAL`, 30 queries, 0 failures) |
| Work writes / reads (p95) | < 2 s (spike < 0.5 s) | 1.37 s (38 503s) | **0.4 ms / 0.4 ms** (0 failures) |
| 40k closing delete | Inside load window | Did not finish | **0.395 s** (`40,000 -> 0`, 40k tombstones) |
| Online backup | Inside load window | Did not finish | **4.321 s** (`4.181 s` CH + `meta.db`, 1.28 GB) |
| Active parts | Bounded | n/a (461.1 MB WAL) | **12 max** (0 errors) |
| Peak RSS (CH / combined) | < 1.5 GB combined | 429 MB VmHWM / 512.4 MB OOM | **1,050.6 MB** CH / **1,098.4 MB** (1.10 GB) combined |
| Pre-backup disk writes | < 5 KB/call | 33.3 KB/call | **5.77 KB/call** (with 64-byte hex hashes + 40k delete) |
| Totals & kill/replay dedup | Exact | Inexact (`-9`) | **Exact** (`257,500`; replay `+125` == `+125`) |

## Rationale for the 1.5 GB Memory Cap and Binary 32-Byte Hashes

- **Why 1.5 GB (and not 512 MB):** A separate 512 MB probe booted ClickHouse idle in `2.01 s` at
  **443.2 MB** RSS, leaving only ~69 MB before OOM—proving 512 MB cannot hold 9M-row queries and
  merges. Under sustained 100 calls/s load with 5,000-job `FINAL` scorecards, 40k-row deletes,
  and online backup, ClickHouse peaked at **1,050.6 MB** RSS (**690.5 MB** cgroup anon) and
  combined ClickHouse + hub RSS peaked at **1.10 GB** (`1,098.4 MB`). Capping the hub slice at
  **1.5 GB (`1536M`)**—`1350M` container limit (`max_server_memory_usage=1150000000`,
  `mark_cache_size=67108864`, `uncompressed_cache_size=0`, all system log tables disabled) plus
  `186M` for `erg-hub`—gives ~438 MB headroom above peak load while keeping the host's other
  service safe.
- **Why binary `FixedString(32)` hashes:** The spike encoded `call_key` and `content_hash` as
  64-byte hex `FixedString(64)` (128 bytes of incompressible entropy per row), causing a 1.27 GB
  9M-row seed and **5.77 KB/call** pre-backup writes (15% over the 5 KB/call bar, also including
  the mid-window 40k-row delete). Switching both columns to binary **`FixedString(32)`** (64 B/row,
  matching SQLite's BLOBs) via HTTP `RowBinary` halves raw hash storage, shrinking the 9M-row
  table to ~0.70–0.75 GB and bringing pre-backup disk writes well under **5 KB/call**.

## Single-Box Installation, Backup, and Upgrade

**Container vs OS package:** Run ClickHouse as a **digest-pinned unprivileged container**
(`clickhouse/clickhouse-server:24.8@sha256:...`) under a user systemd unit (Podman Quadlet
preferred; Docker user unit supported). Compared to an OS package, a pinned container: (1) avoids
distro packaging drift across Ubuntu/Debian/Arch and makes rollbacks deterministic; (2) runs as
the owner's UID/GID (`--user uid:gid`) with all state under `~/.local/share/erg-hub/clickhouse/`
(`0700`/`0600`), matching TD-002's rootless user-service model; (3) enforces hard `MemoryMax`
and `CPUQuota` cgroup bounds directly; and (4) binds strictly to `127.0.0.1:18123` (never
`0.0.0.0` and avoiding default port `8123` collisions). Operators who already manage an OS
ClickHouse package may pass `--clickhouse-url http://127.0.0.1:<port>` to skip container setup.

- **Data and config layout:** `~/.local/share/erg-hub/clickhouse/{data,logs,backups,config.d,users.d}`
  (`0700`). `config.d/no-logs.xml` sets loopback listen, memory/cache caps, and removes all
  system log tables; `config.d/backups.xml` exposes `/backups` as ClickHouse disk `backups`;
  `users.d/loopback.xml` grants access only inside the loopback-published container.
- **Backup (`erg hub backup`):** Runs ClickHouse online `BACKUP TABLE hub.calls TO Disk('backups',
  '<label>')` and SQLite online `.backup()` of `meta.db` into one timestamped bundle with a
  SHA-256 manifest, verifies both artifacts, and retains 7 copies (skipping if free disk is below
  estimated bundle size + 5 GB). `access.db` is never backed up.
- **Restore (`erg hub restore BUNDLE`):** Stops `erg-hub`, verifies manifest + SQLite integrity
  (refusing if healthy live data is newer unless `--discard-newer`), runs ClickHouse `RESTORE
  TABLE` into a clean target, atomically swaps `meta.db`, disables closing, and invokes
  `access.db`'s `before_swap` hook so every computer bumps generation and resyncs.
- **Upgrade & rollback:** Stop `erg-hub`, run `erg hub backup`, pull the new pinned ClickHouse
  image digest and install the replacement `erg` wheel into `venv-VERSION`, switch units, start
  ClickHouse then `erg-hub`, and verify `/healthz` (ClickHouse ping + `meta.db` check). Roll back
  by restoring the previous image digest, previous venv, and pre-upgrade backup.

## Release Gate (Supersedes ADR-004 Gate)

Run `scripts/measure-hub-load.py` on a quiet host (`iowait < 15%` over 60 s, `load < 4`) for 30
minutes with 9M seeded calls (`FixedString(32)`), 20k jobs, `CPUQuota=50%`, combined memory cap
**1.5 GB**, 100 calls/s offered (8×500 + 2×50 senders), 5k-job scorecard every 10 s, 10 work
pairs/min, one ≥30k-call daily closing, and one online backup:

- **All offered calls accepted (100 calls/s)**; every scorecard and work request answered.
- **Batch p99 < 5 s**; **scorecard p95 < 2 s**; **work p95 < 2 s**.
- **Combined peak RSS < 1.5 GB**; **pre-backup disk writes < 5 KB/call**; **active parts bounded**
  (zero `too many parts` errors).
- **Closing and backup finish inside the 30-minute window**; post-run totals are exact; backup
  passes verification; mid-batch kill, closing kill, and backup restore + resync tests match an
  uninterrupted hub.

## Consequences

- `erg` retains zero third-party Python runtime dependencies (ADR-003) by talking to ClickHouse
  over stdlib HTTP + `RowBinary`.
- Cross-store writes (`calls` in ClickHouse, receipts/work/closing in `meta.db`) are not a single
  ACID commit; crash safety relies on persisting a per-computer bounded row in `pending_batches`
  (payload `<= 2 MiB + 1 B`, pre-batch `undo` snapshot `<= 256 KiB + 1 B`, persisted `query_ids`
  `<= 64`, compressed `attempted` locations `<= 256 KiB + 1 B`, validated before insert) and
  monotonic `ver` (`tomb_ver < live_ver`) in `meta.db` before idempotent `ReplacingMergeTree(ver)`
  writes (with explicit `query_id`, `is_deleted` tombstones, and full peer `apart`
  reconciliation). Startup (`initialize()`, non-fatal and surfaced in `health()`) lists only
  computer IDs via `pending_computers` (and `health()` reads `pending_summary`) before decoding each
  computer's pending row one at a time inside `_recover_computer`'s error handler, so one corrupt
  row (including malformed `touched_sessions`) never aborts startup, health, or other computers. On
  startup and before that computer's next `accept_batch()` under the `(meta.db, ClickHouse)` writer
  lock, transient `503` failures retry cleanly while permanent errors isolate only that computer
  (`last_error` persisted) until resolved or rolled back with `discard_pending_batch(machine)`—which
  runs `settle_queries` (`KILL QUERY ... SYNC`, `SYSTEM FLUSH ASYNC INSERT QUEUE`, and
  `system.processes` / `system.asynchronous_inserts` verification) before reading ClickHouse, keeps
  the pending entry with an error if ClickHouse cannot confirm queries settled, and fences every
  attempted own location and peer copy above `max_attempted_ver` while restoring prior live rows
  without clobbering newer peer commits—committing `receipts`/`review_prices` and clearing
  `pending_batches` atomically on success, filtering `is_deleted = 0` with
  `do_not_merge_across_partitions_select_final=1` on `calls FINAL` reads, and committing
  `closed_calls` tombstones before ClickHouse closing deletes.
- Single-box installs now require Podman or Docker (or a pre-existing local ClickHouse package)
  and 1.5 GB RAM instead of 512 MB.
- The SQLite WAL checkpoint workaround stack from `easel/erg-hub-load-harness` (`2165651..93a2e90`)
  and `session_totals` are removed.
