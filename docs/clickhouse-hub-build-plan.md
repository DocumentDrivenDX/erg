# ClickHouse Hybrid Hub Build Plan

Ordered work breakdown for implementing [ADR-005](helix/02-design/adr/ADR-005-clickhouse-hybrid-hub-store.md)
(ClickHouse `ReplacingMergeTree` for `calls` + tiny local SQLite `meta.db` for receipts, work,
and closing metadata, under a 1.5 GB combined memory cap and zero third-party Python runtime
dependencies).

Each job is scoped for one worker: **at most 5 files** and **~180–250 lines** of code change,
passing `make quality` on its own before the next job lands. Model tiers: **Qwen4** for
straightforward extraction, config, and mechanical cleanup; **Hydrogen** for protocol, query,
crash-consistency, and harness implementation; **Codex sol** for hard correctness review on
cross-store boundaries, exact scorecard parity, and release-gate sign-off.

---

## Ordered Worker Jobs

### Job 1: Storage interface isolating the hub from the engine
- **Model tier:** Hydrogen (implement) + **Codex sol** (review boundary and ADR-003 cycle/stdlib rules)
- **Size:** ~200 LOC, 4 files
- **Files to touch:** `erg/hub_backend.py` (new), `erg/hub_store.py`, `erg/hub_http.py`, `tests/test_hub_backend.py` (new)
- **Spec:** Define a narrow `HubStore` interface (`initialize`, `accept_batch`, `accept_work`, `delivery_status`, `scorecard`, `close_expired`, `run_daily_closing`, `status`, `health`, `close`) so `hub_http.Server` and CLI never call SQLite primitives directly. Wrap the existing SQLite store behind this interface first so all current tests remain green and later jobs swap backends cleanly without touching HTTP framing or auth. Keep `erg/hub_backend.py` stdlib-only and acyclic.
- **Proving tests:** `tests/test_hub_backend.py` (contract tests run against an adapter mock and the SQLite adapter) plus existing `tests/test_hub_end_to_end.py`.

### Job 2: ClickHouse stdlib HTTP + `RowBinary` client and `calls` schema
- **Model tier:** Hydrogen (implement) + Qwen4 (mock HTTP unit tests)
- **Size:** ~240 LOC, 3 files
- **Files to touch:** `erg/hub_clickhouse.py` (new), `tests/test_hub_clickhouse_client.py` (new), `tests/test_hub_rowbinary.py` (new)
- **Spec:** Build a zero-dependency `http.client` client for loopback ClickHouse (`127.0.0.1:<port>`): connection reuse, timeouts, URL-encoded query parameters, `ping()`, and `HubError(503, "unavailable")` error mapping. Define the `calls` DDL (`ReplacingMergeTree(ver)`, `PARTITION BY toYYYYMM(toDateTime(if(ts < 4294967295, ts, 4294967295), 'UTC'))`, `ORDER BY (session, call_key, computer)`) with **binary `FixedString(32)`** for `call_key` and `content_hash`, `is_deleted UInt8` tombstones, and monotonic `ver UInt64` allocated by `meta.db` (keeping full SQLite `[1, 2^63 - 1]` range for `generation` and `revision`). Implement `struct`-based `RowBinary` serialization/deserialization for batched `async_insert=1&wait_for_async_insert=1` (`async_insert_busy_timeout_ms=200`, optional validated `query_id`), synchronous `settle_queries` (`KILL QUERY ... SYNC`, `SYSTEM FLUSH ASYNC INSERT QUEUE`, and `system.processes`/`system.asynchronous_inserts` checks), and parameterized `TabSeparated`/`RowBinary` reads (filtering `is_deleted = 0` by default on `query_calls` and pinning `do_not_merge_across_partitions_select_final=1` on `calls FINAL` queries).
- **Proving tests:** `tests/test_hub_rowbinary.py` (round-trip binary encoding for all 20 columns, null/zero tokens, exact 32-byte keys, max int64/uint64 boundaries, UTC partition key clamping) and `tests/test_hub_clickhouse_client.py` (fake loopback HTTP server verifying query params including `query_id` and `do_not_merge_across_partitions_select_final=1`, `settle_queries` SQL sequence and error mapping, retries/503 mapping, and timeout handling).

### Job 3: Tiny SQLite `meta.db` store for receipts, work, sessions, and closing state
- **Model tier:** Qwen4 (implement & tests)
- **Size:** ~230 LOC, 3 files
- **Files to touch:** `erg/hub_meta.py` (new), `erg/hub_prices.py`, `tests/test_hub_meta.py` (new)
- **Spec:** Extract the small (<20 MB) transactional tables into `meta.db` (`META_LAYOUT = 4`, explicitly rejecting older layouts 1–3): `computers`, `receipts`, `pending_batches` (keyed by `computer`, storing compressed authenticated payload `<= 2 MiB + 1 B`, pre-batch `undo` snapshot `<= 256 KiB + 1 B`, persisted `query_ids`, compressed `attempted` locations `<= 256 KiB + 1 B`, and `last_error`, listed via lazy `pending_computers` / `pending_summary` / `has_pending_batch` / `pending_discard_info` without bulk JSON or blob loading), `hub_state`, `hub_jobs`, `hub_reviews`, `hub_job_sessions`, `sessions`, `session_copies`, `models`, `review_prices` (bound to `content_hash`), `review_models`, `closed_calls`, `closed_jobs`, `closed_ambiguous`, `late_calls`, and `hub_closing` (omitting `calls` and `session_totals`). Use an 8 MB cache and ordinary SQLite WAL autocheckpoint (`wal_autocheckpoint=1000`, `synchronous=FULL`). Implement `accept_work`, `delivery_status`, session-ID allocation/parent consensus, receipt/sequence/pending-batch validation, monotonic `ver` allocation (`count >= 1`), and `closed_calls` lookup/recording.
- **Proving tests:** `tests/test_hub_meta.py` (work revisions, immutable-field 409, settled-job 409, layout rejection of versions 1–3, receipt replay/conflict, per-computer lazy pending-batch queries, `query_ids`/`attempted` persistence, malformed JSON rejection, monotonic-`ver` state, session parent agreement/disagreement, and closing state persistence).

### Job 4: Hybrid `accept_batch` with conflict checks and idempotent crash ordering
- **Model tier:** Hydrogen (implement) + **Codex sol** (hard review on crash window and conflict semantics)
- **Size:** ~240 LOC, 4 files
- **Files to touch:** `erg/hub_hybrid.py` (new), `erg/hub_clickhouse.py`, `erg/hub_meta.py`, `tests/test_hub_hybrid_ingest.py` (new)
- **Spec:** Implement `HybridStore.accept_batch` serialized per `(meta.db, ClickHouse)` backend pair (in-process + `flock`): automatically recover per-computer pending rows on startup (`initialize()` listing IDs via `pending_computers` and decoding each row inside `_recover_computer`'s error handler so malformed metadata isolates only that computer while `health()` reads `pending_summary`) and before that computer's next `accept_batch()`, keeping decompression streaming-bounded (`<= MAX_BATCH` / `<= 256 KiB`), validating RowBinary encoding before writing `pending_batches`, and persisting explicit `query_id`s (`<= 64`) and attempted write locations (`<= 256 KiB + 1 B`); retry transient `503` errors while recording `last_error` on permanent failures (blocking only that computer until `discard_pending_batch(machine)` settles pending ClickHouse queries via `settle_queries`—refusing and keeping the pending entry if ClickHouse cannot confirm them finished or killed—then tombstones attempted locations and fences prior/peer copies above `max_attempted_ver`); query ClickHouse (`SELECT ... FROM calls FINAL WHERE call_key IN (...) AND is_deleted = 0` with `do_not_merge_across_partitions_select_final=1`) to enforce exact 409 same-version/different-hash rejection, emit `is_deleted = 1` tombstones on session/UTC-month moves (`tomb_ver < live_ver`), and reconcile `apart` (`0 -> 1` and `1 -> 0`) on every live copy (including peers and replays); stream new/updated rows + tombstones to ClickHouse via `RowBinary` `async_insert=1&wait_for_async_insert=1`; then atomically commit `computers`, `receipts`, sessions, `late_calls`, content-hash-validated `review_prices`, and `pending_batches` cleanup in `meta.db`.
- **Proving tests:** `tests/test_hub_hybrid_ingest.py` (batch replay, 409 digest/hash/resync conflicts, downward/large SQLite-range revisions, session/same-session month move tombstones + live-only/tombstone-only crash recovery, bidirectional peer `apart` reconciliation on replay, content-hash `review_prices` invalidation + old-session refresh across replay, backend-pair locking across instances, streaming-bounded decompression, per-computer failure & malformed `touched_sessions` isolation + lazy startup/`health()` + ambiguous-timeout `discard_pending_batch` query settlement refusal and attempted-location/peer fencing, and injected crash between ClickHouse insert and `meta.db` commit).

### Job 5: Scorecard reads with `FINAL` and zero-tolerance parity
- **Model tier:** Hydrogen (implement) + **Codex sol** (hard review on exact pricing/rounding and `FINAL` rules)
- **Size:** ~220 LOC, 4 files
- **Files to touch:** `erg/hub_scorecard.py`, `erg/hub_hybrid.py`, `tests/test_hub_scorecard.py`, `tests/test_hub_comparison.py`
- **Spec:** Replace `session_totals` lookups in scorecard evaluation with ClickHouse `FINAL` (`AND is_deleted = 0`, `do_not_merge_across_partitions_select_final=1`) queries over the linked sessions of selected jobs: aggregate ordinary single-job sessions (`apart = 0`) in ClickHouse grouped by `(session, model, price_group)` and fetch row-level `FINAL` copies for `apart = 1` or multi-job shared sessions. Keep `hub_jobs`, `hub_reviews`, `sessions` parent walks, `closed_jobs`, and `closed_ambiguous` on one consistent `meta.db` read snapshot.
- **Proving tests:** `tests/test_hub_scorecard.py` (golden fixture checks 1–5 from `TD-002-scorecard-fixture.md`) and `tests/test_hub_comparison.py` (randomized history parity against `tests/hub_reference.py` with zero tolerance, run against ClickHouse or a faithful in-process stub + live ClickHouse integration tag).

### Job 6: Hybrid closing delete path and crash-safe sweep
- **Model tier:** Hydrogen (implement) + **Codex sol** (hard review on settlement atomicity and live-growth races)
- **Size:** ~220 LOC, 4 files
- **Files to touch:** `erg/hub_hybrid.py`, `erg/hub_meta.py`, `erg/hub_clickhouse.py`, `tests/test_hub_group_walk.py`
- **Spec:** Adapt `_closing_groups` to seed expired sessions from ClickHouse (`SELECT DISTINCT session FROM calls FINAL WHERE ts < ? AND is_deleted = 0` with `do_not_merge_across_partitions_select_final=1`) and unsettled jobs from `meta.db`, expanding connected components via `meta.db` links/parents and ClickHouse shared-key lookups (skipping any group touching a computer with an unresolved `pending_batches` row). For each ready group: re-verify `_ready` and `_grew`, commit `closed_jobs`, `closed_ambiguous`, `closed_calls`, and `review_prices` deletion in `meta.db`, then run ClickHouse `DELETE FROM calls WHERE session IN (...) SETTINGS mutations_sync = 1`. Add a startup/pre-closing sweep that deletes any residual ClickHouse rows whose `call_key` is already in `closed_calls`, making crashes between `meta.db` commit and ClickHouse delete self-healing.
- **Proving tests:** `tests/test_hub_group_walk.py` (connected-group isolation, held-open groups, late-call rejection after closing, and injected crash between `meta.db` commit and ClickHouse `DELETE` followed by sweep recovery).

### Job 7: Online backup and safe restore for the hybrid bundle
- **Model tier:** Hydrogen (implement) + **Codex sol** (review atomic swap and never-unlink-live-data invariants)
- **Size:** ~230 LOC, 4 files
- **Files to touch:** `erg/hub_service.py`, `erg/hub_clickhouse.py`, `erg/cli.py`, `tests/test_hub_service.py`
- **Spec:** Extend `erg hub backup` to produce a single timestamped bundle containing ClickHouse `BACKUP TABLE calls TO Disk('backups', '<label>')`, SQLite online `.backup()` of `meta.db`, and a SHA-256 manifest (`0600` files, `0700` dir, parent dir fsynced, 7 retained, free-space guard = bundle estimate + 5 GB, never touching `access.db`). Extend `erg hub restore` to verify manifest and SQLite integrity, refuse overwriting newer healthy live state unless `--discard-newer`, restore ClickHouse via `RESTORE TABLE` (staged swap so live data is never unlinked on error), atomically replace `meta.db`, disable closing, and run the `before_swap` resync hook.
- **Proving tests:** `tests/test_hub_service.py` (online backup under concurrent writes, retention pruning, corrupt-manifest refusal, newer-live-data refusal, failed restore leaves live store intact, and full backup->mutate->restore->resync round-trip).

### Job 8: Health report, then defer SQLite WAL removal while that store can still be selected
- **Model tier:** Qwen4 (mechanical removal & test cleanup)
- **Size:** health fields now; WAL deletion later, ~180 LOC
- **Files to touch now:** `erg/hub_hybrid.py`, `erg/hub_store.py`, `tests/test_hub_end_to_end.py`, `tests/test_hub_hybrid_ingest.py`, and this plan. `GET /healthz` already spreads `backend.health()` from `erg/hub_http.py`, so the HTTP server does not open its own ClickHouse client.
- **Also in scope, left unchanged:** `erg/hub_http.py` (checkpoint worker still serves the SQLite hub), `erg/hub_calls.py`, `erg/store.py`, `erg/hub_scorecard.py`, `erg/hub_service.py`, `tests/test_hub_store.py`, `tests/test_hub_comparison.py`.
- **Spec:** Keep every existing `/healthz` field. Add `"store": "sqlite"` or `"store": "hybrid"`. For the hybrid store, `health()` also returns `"clickhouse": {"reachable": bool, "active_parts": int or null}`. A failed ping or a failed part-count query does not raise; `active_parts` is null. `meta.db` is still reported through `pending_batches` and `failed_pending_batches`, and `status` is `degraded` when ClickHouse is down, meta cannot be read, or a batch is pending.
- **Still required while the SQLite hub can be selected:** background PASSIVE checkpoint worker, 256 MiB `CHECKPOINT_HARD_WAL_BYTES` 503 gate, `bounded_checkpoint`, `wal_autocheckpoint=0` on the HTTP writer, 64 MB writer cache and 16 MB reader cache, `session_totals` maintenance, and the WAL-thrash tests. `erg/store.py:passive_checkpoint` stays anyway (used by `erg/project_rollups.py` and `tests/test_managed_checkpoint.py`). `meta.db` already uses an 8 MB cache and `wal_autocheckpoint=1000` in `erg/hub_meta.py`.
- **Deletable once the SQLite hub cannot be selected:** `erg/hub_http.py` checkpoint loop, `before_write`, `note_write`, hard-WAL 503 gate, `READ_CACHE_KIB`, and the WAL keys on `/healthz`; `erg/hub_store.py` `bounded_checkpoint`, `CACHE_KIB = 64 * 1024`, and `CHECKPOINT_PAGES = 16384`; `erg/hub_calls.py` `session_totals`, `Writer._write_totals`, `totals()`, and `adopt_card()` regrouping; the SQLite `session_totals` reads in `erg/hub_scorecard.py`; `session_totals` in `erg/hub_service.py` `REQUIRED_TABLES`; and the tests that pin those pragmas and totals (`tests/test_hub_store.py`, `tests/test_hub_comparison.py`, the WAL cases in `tests/test_hub_end_to_end.py`).
- **Proving tests:** `tests/test_hub_end_to_end.py`, `tests/test_hub_hybrid_ingest.py`, `tests/test_managed_checkpoint.py`, `tests/test_project_rollups.py`, plus `scripts/quality.py` lint and types.

### Job 9: Single-box ClickHouse install, config, and systemd/Quadlet units
- **Model tier:** Qwen4 (config/unit templates & tests) + Hydrogen (upgrade/rollback lifecycle)
- **Size:** ~240 LOC, 5 files
- **Files to touch:** `erg/hub_install.py` (new), `erg/hub_service.py`, `erg/cli.py`, `tests/test_hub_install.py` (new), `docs/helix/02-design/technical-designs/TD-002-self-hosted-server.md`
- **Spec:** Implement `erg hub install`, `erg hub upgrade`, and `erg hub uninstall` for the hybrid stack: create `~/.local/share/erg-hub/clickhouse/{data,logs,backups,config.d,users.d}` (`0700`); write `no-logs.xml` (`max_server_memory_usage=1150000000`, `mark_cache_size=67108864`, `uncompressed_cache_size=0`, all system log tables removed), `backups.xml`, and `users.d/loopback.xml`; generate a digest-pinned ClickHouse user unit (Podman Quadlet or Docker user unit, `--user uid:gid`, `127.0.0.1:18123:8123`, `MemoryMax=1350M`, `CPUQuota=50%`) plus `erg-hub.service` (`MemoryMax=186M`, combined `1.5 GB` slice). Support `--clickhouse-url` for pre-existing OS packages and document the layout in TD-002.
- **Proving tests:** `tests/test_hub_install.py` (generated XML/unit validation, strict loopback bind checks, permissions `0700`/`0600`, `--clickhouse-url` opt-out, upgrade/rollback dry runs).

### Job 10: Load harness on ClickHouse hybrid + ADR-005 release gate
- **Model tier:** Hydrogen (implement & run gate on quiet `forseti`) + **Codex sol** (hard review of gate accounting & sign-off)
- **Size:** ~250 LOC, 4 files
- **Files to touch:** `scripts/measure-hub-load.py`, `tests/test_measure_hub_load.py`, `scripts/spike-hub-clickhouse.py` (delete), `docs/helix/04-build/implementation-plan.md`
- **Spec:** Point `scripts/measure-hub-load.py` at the ClickHouse hybrid (`0.5 CPU`, `1.5 GB` combined cap), seeding 9M `FixedString(32)` calls and 20k jobs and enforcing every ADR-005 gate: 100 calls/s accepted, batch p99 < 5 s, scorecard & work p95 < 2 s, combined RSS < 1.5 GB, pre-backup disk writes < 5 KB/call, bounded active parts, mid-load ≥30k closing + online backup inside 30 minutes, exact totals, plus kill/restore recovery checks. Remove throwaway `scripts/spike-hub-clickhouse.py`.
- **Proving tests:** `tests/test_measure_hub_load.py` (unit tests for gate thresholds, RSS/disk-write/part-count failures, and recovery verification) plus one full 30-minute ADR-005 gate run on a quiet `forseti`.

---

## What to Delete from the Old Branch (`easel/erg-hub-load-harness`)

Keep the branch's harness gate hardening (`7594695..919fcc0`), outward closing-group walk (`5191aea` + `tests/test_hub_group_walk.py`), chunked `IN` queries, and backup parent-dir fsync (`_fsync_dir`). Delete the SQLite WAL-thrash workarounds and throwaway spike artifacts below:

| Item | Old commits | Action |
|---|---|---|
| `erg/hub_http.py`: `_checkpoint_loop`, `_start_checkpoint_worker`, `before_write`, `note_write`, `_record_checkpoint`, `_wal_path`, `_wal_bytes`, `wal_autocheckpoint=0`, `CHECKPOINT_*` constants, `READ_CACHE_KIB`, pooled `_readers` cache, WAL fields in `status()` | `2165651`, `137b3f6`, `28d79f5`, `93a2e90` | **Keep** while the SQLite hub can be selected. `/healthz` already spreads `backend.health()` and now adds `store` plus hybrid `clickhouse.reachable` / `active_parts`. Delete the WAL worker with the SQLite store. |
| `erg/hub_store.py`: `bounded_checkpoint()`, oversized `CACHE_KIB = 64 * 1024`, `CHECKPOINT_PAGES = 16384` | `137b3f6`, `28d79f5`, `93a2e90` | **Keep** for the selectable SQLite hub. `meta.db` already uses 8 MB and `wal_autocheckpoint=1000`. |
| `erg/hub_calls.py`: `session_totals` table, `Writer._write_totals()`, `totals()`, `adopt_card()` total regrouping | pre-branch (`ADR-004`) | **Keep** until the SQLite scorecard is gone. Hybrid scorecards already use `calls FINAL`. |
| `tests/test_hub_end_to_end.py`: background PASSIVE checkpoint, 256 MiB hard-WAL 503, and `bounded_checkpoint` fallback tests | `2165651`, `137b3f6`, `28d79f5`, `93a2e90` | **Keep** with the SQLite server. Job 8 adds the `store` / hybrid health assertions beside them. |
| `scripts/spike-hub-clickhouse.py` | `14194d9` | **Delete** in Job 10 once `scripts/measure-hub-load.py` runs the real hybrid |
| `erg/store.py`: `passive_checkpoint()` | `2165651` (untouched; pre-existing) | **DO NOT DELETE** — still used by `erg/project_rollups.py` and `tests/test_managed_checkpoint.py` |
| `erg/store.py`: `open_readonly(..., check_same_thread=...)` | `2165651` | **Keep or simplify** only if `erg/hub_meta.py` no longer needs cross-thread pooling |
