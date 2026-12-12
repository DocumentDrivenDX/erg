---
ddx:
  id: erg.adr.004
  status: accepted
  links: [prd, erg.architecture, erg.central-delivery, erg.adr.003]
---
# ADR-004: SQLite as the store for a self-hosted erg server

## Context

The owner wants erg to run a central server on one small, always-on Linux computer
("the host"), without Databricks. The host also runs another service that must not be
disturbed. About eight computers send; one person and one bot read; load is tens of
thousands of model calls a day at most. [TD-002](../technical-designs/TD-002-self-hosted-server.md)
holds the design. This ADR chooses the store.

## Decision

Accepted on 2026-12-12.

Use **SQLite**, one file, written by one erg process. Do not add DuckDB or ClickHouse.

1. Erg already reports from SQLite. Even `/databricks` first copies Delta items into
   a private SQLite file, then runs the shared reports there (`erg/cloud_dashboard.py`).
   Another engine would mean porting working code to gain speed this load does not need.
2. It adds nothing to install, and ADR-003's dependency-free runtime stands.
3. Databricks remains a separate, unchanged destination. The two share CONTRACT-006's
   wire format, not a storage plug-in interface.

## Proposed change (2026-12-12): keep SQLite, replace the layout

Status: proposed. Until the owner accepts it, the decision above and the merged code stand.

1. Keep SQLite. Do not build a second database backend.
2. Stop using the local ledger's tables on the server. Keep one narrow row per call and
   totals per session, as in
   [TD-002 section 9](../technical-designs/TD-002-self-hosted-server.md#9-proposed-storage-layout).
3. Handle one batch at a time, and keep connections free for scorecards and work.
4. Keep the wire contract.
5. Design for 100 calls a second, and pass the [release gate](#release-gate) before real data.

### What was wrong

Profiling the merged code at one million calls found four faults:

- **Too many random index pages.** A call is stored four times. Seven indexes on long random
  keys make 94–95% of the journal bytes: 75 KB per call in 500-call batches, 118 KB in
  50-call batches. The `llm` and `call_winner_rows` tables and their indexes take about half
  the CPU, and commit and checkpoint a third. Dropping any one index saves at most 8%.
- **One scorecard query has no index.** For each linked call, `_attributed_copies` reads every
  call of that agent: 96 s for 20 jobs with 1,000 calls. A 5,000-job scorecard would take
  hours with no load. An index on `(tool, uid)` cuts it to 15.6 CPU seconds.
- **Connections run out.** Eight senders hold all eight places, and everything else is closed
  without a reply.
- **Default SQLite settings.** Every request opens a connection with a 2 MB cache and
  checkpoints almost every batch. Better settings still leave over 100 KB written per call.

### Evidence so far

A throwaway version ran with one million invented calls and 20,000 jobs over loopback HTTPS.
The server and its database had half a core and 512 MB. Eight computers sent 500-call batches.

| On a real disk | Merged code | New layout, SQLite | New layout, PostgreSQL 18.7 |
|---|---:|---:|---:|
| Calls/s at full speed, three 60-second runs | 72–194 (earlier) | 1,308–1,692 | 1,483–1,667 |
| Batch p99 at full speed | failed | 3.6 s; failed; 9.3 s | 8.0 s; 3.0 s; 7.2 s |
| Scorecard p95 at full speed | none answered | 0.93–0.98 s | 1.16–1.36 s |
| Batch p99 at 250 calls/s, one 60-second run | not run | 0.93 s | 1.08 s |
| Scorecard p95 at 250 calls/s, one 60-second run | not run | 0.53 s | 0.77 s |
| Disk bytes per call, 500-call batches | 235 KB | 15–18 KB | 2.5–3.2 KB |
| Disk bytes per call, 50-call batches | 281 KB | 16–28 KB | 13 KB |
| Stored bytes per call | 2,540 | 110 | 211 |

What this does **not** show:

- **Nine million calls on disk.** That size ran only in memory, for 20 and 25 seconds.
- **The proposed settings at a steady rate.** The SQLite trial at 250 calls/s checkpointed
  every second in a second thread. The proposal checkpoints at 64 MB in the writer.
- **That the two databases are equally fast.** Three short runs on a shared computer overlap,
  which proves neither a difference nor equality. SQLite is chosen because it is fast enough
  and has fewer parts to install, back up and upgrade, and PostgreSQL would need a driver that
  ADR-003 does not allow.
- **That grouped commits are useless on disk.** They did not help in one short trial in memory,
  and 100 calls/s does not need them. They are left out.
- **Quiet conditions.** Other programs ran, including a leftover scan of ours on one core.
- **The full rules.** The trial matched the merged scorecard on 603 sequences, apart from
  differences of $0.000001 from rounding. Review prices, settling, deletion, price changes,
  backup under load, crashes and restore were not tried. It used shorter keys than proposed.

Disk bytes come from the device counter and include some from other programs. The per-process
`write_bytes` figures elsewhere in this ADR may be too high: on this kernel and file system,
one test counted 78 KB for each 4 KB page written.

### Target and size

The real load averages under one call a second. The only heavy case is a full resend, so the
target is **100 calls a second**. At that rate, resending nine million calls takes about
25 hours. The 250 calls/s results are information only.

Full keys and digests add roughly 60 bytes to the 110 measured, so expect about 170 bytes a
call: 1.5 GB for nine million calls, and about 15 GB with eight backup copies and the journal.
Deleted calls leave a key of about 50 bytes for good. That is 0.5 GB a year at 30,000 calls a
day and 1.8 GB at 100,000, before backups. These sizes are estimates; the gate measures them.

## Comparison

| | SQLite | DuckDB | ClickHouse |
|---|---|---|---|
| Runs as | Library in Python | 66 MB library in our process | Separate server to run and tune |
| Memory | 43 MB peak (measured) | 612 MB peak with a 512 MB engine limit (measured) | Vendor guide: at least 8 GB in total; as little as 2 GB with tuning and slow ingest |
| Disk for 1M calls | 1,042 MB, erg's full schema | 538 MB, two tables and few indexes | Not measured; expected smallest |
| Write while reading | One writer, many readers, including other processes | Fine within one process; a second process needs its newer client-server protocol | Built for it |
| Retry without duplicates | Primary key and upsert in one transaction | Same | `ReplacingMergeTree` removes duplicates eventually; reads need `FINAL` |
| Upgrade | Comes with Python | Pin and test a fast-moving package and its file format | Server upgrades and config |
| Backup | Built-in online copy: 1 GB in 1.2 s (in memory) | Checkpoint and copy, or export | `BACKUP` plus its own config |
| Existing SQL | All: schema, triggers, projections, reports | Call-deduplication view ran unchanged; triggers, projections and migrations need porting | Rewrite upserts, triggers and most reports |
| Delta `MERGE` | `INSERT … ON CONFLICT DO UPDATE`; reducer already in `central/erg_central/canonical.py` | Same shape | No direct match |

### Measurement

A throwaway script wrote invented calls in batches of 500 on a 16-thread Ryzen 7 4800H
laptop, with SQLite 3.54.1 and DuckDB 2.0.1. SQLite used erg's real `store.ingest`.
DuckDB used set-based upserts into two equivalent tables, so this is a check of fitness
and not a like-for-like race. ClickHouse was not run.

| | SQLite | DuckDB |
|---|---:|---:|
| 1M calls, memory-backed disk | 5,366 calls/s | 4,675 calls/s |
| 50,000 calls, real disk | 1,291 calls/s | 3,698 calls/s |
| Slowest batch while reading, real disk | 756 ms | 434 ms |
| Deduplicated 30-day total, 1M calls | 3.2 s | 1.1 s |
| Usage for 1,000 linked sessions (20,046 calls) | 0.39 s | not run |
| Resending a batch changes totals | no | no |

On the real disk SQLite took a full 50,000-call day in 39 seconds. The scorecard looks up
linked sessions by index, so it avoids the full scan where DuckDB wins. The host itself has
not been measured.

**Local and gateway reports still scan everything.** `session_usage.calls` uses the index
only for agents' own sessions. For `local` and `gateway` records, and for any total over all
calls, it goes through the full deduplicated call list, so cost grows with what is kept. The
hub avoids this by not accepting those two record types; erg's existing dashboard does not.

These tests wrote, read and backed up mostly one at a time. The release gate below is what
could still overturn this choice.

## Release gate

One gate, passed before real data. It replaces the earlier mixed-load test and its 250 calls/s
limit. It needs a real disk, the settings in TD-002 section 9, half a core, 512 MB and a seed
of nine million calls and 20,000 jobs.

**Load, 30 minutes.** Ten computers offer 100 calls a second between them: eight in 500-call
batches, as in a resend, and two in 50-call batches. A 5,000-job scorecard is asked for every
ten seconds, and ten jobs with reviews arrive a minute. One backup and one daily closing, with
at least 30,000 calls to delete, run during it.

| Must hold | Limit |
|---|---|
| Calls accepted | All that are offered, 100 a second |
| Slowest 1% of batches | Under 5 seconds |
| Slowest 5% of scorecards and of work requests | Under 2 seconds |
| Memory; journal | Under 512 MB; under 1 GB |
| Answers | Every scorecard and work request is answered; a batch may get 503 and be resent |
| Totals | Exact afterwards, and the backup passes its check |

Record disk writes and stored bytes per call. Repeat the run once if a figure is within 20%
of its limit. If a limit fails, fix and rerun. If it fails again, this ADR reopens.

**Stops and restore.** These need no load, and use a small ledger:

- Kill the server just before a commit, after the commit but before the reply, during a
  checkpoint, during a closing and during a backup. After a restart and a resend, totals match
  a server that was never killed.
- Restore a backup, resync every computer and have Dispatcher resend. Include corrections,
  new jobs and jobs settled after the backup. Results match a server that was never restored.

## Earlier runs of the merged code

Preparing nine million calls in the merged layout failed twice, after 101 GB and 55 GB of
counted writes. The loader wrote 11 KB per call at first and 28 KB by two million calls. An
early PostgreSQL attempt reached its write limit before anything was measured. The runs below
stand as the record that the merged layout does not fit.

### Reduced qualification at one million calls

Three 180-second mixed-load trials each started from a fresh copy of the
same seed: one million calls, 20,000 jobs and their reviews. The seed took
69.3 seconds, occupied 2.126 GB and wrote 3.702 GB. The trials used the normal
hub over loopback HTTPS with SQLite WAL and `synchronous=FULL`, eight senders with 500-call
batches, 50 work submissions per minute, a 5,000-job scorecard every five
seconds, and an online backup starting after 90 seconds. Each hub was limited
to half a CPU core and 512 MB of memory with swap disabled. Settling and
deletion were outside this trial.

The shared host had a Ryzen 7 4800H (8 cores, 16 threads), 66.8 GB of RAM,
and compressed Btrfs on NVMe SSD. SQLite was 3.54.1. The one-minute load
average at seed start was 1.61, with 38.2 GB of RAM available. At the start
of the three mixed trials the one-minute averages were 2.48, 1.39 and 1.68.

Throughput counts calls acknowledged inside the send window. The final
reconciliation includes acknowledgments received while in-flight requests
finished. A latency percentile fails when failed requests reach its tail
threshold. Percentiles of successful requests alone are diagnostic. Hub
write bytes are the process's Linux `write_bytes` delta divided by calls
acknowledged in the corresponding interval. They include journal and
checkpoint writes charged to the hub and are separate from SSD-internal
writes.

| Measure | Mixed 1 | Mixed 2 | Mixed 3 |
|---|---:|---:|---:|
| Acknowledged calls/s, target at least 250 | 194.44 | 113.89 | 72.22 |
| Batch p99, target under 5 s | Failed | Failed | Failed |
| Successful-only batch p99, seconds | 30.51 | 29.59 | 29.66 |
| Scorecard p95, target under 2 s | Failed | Failed | Failed |
| Scorecard responses received / attempts | 0 / 36 | 0 / 36 | 0 / 36 |
| Peak memory, cgroup / process RSS, MB | 512 / 110.0 | 512 / 110.8 | 512 / 156.3 |
| Peak WAL, MB, target under 1,000 | 335.90 | 642.26 | 426.95 |
| Final new calls in SQLite / acknowledged | 38,000 / 36,500 | 23,500 / 21,500 | 14,500 / 13,500 |
| Hub bytes written per acknowledged call before backup | 154,090 | 121,220 | 137,823 |
| Hub bytes written per acknowledged call through request drain, with backup active | 154,288 | 131,118 | 147,719 |
| Backup check | Incomplete | Incomplete | Incomplete |
| Requests lost specifically to a database lock | Unmeasured | Unmeasured | Unmeasured |

The workload consumed the half-core quota. Near the end of runs 2 and 3 the
scope had been CPU-throttled in about 98% of scheduling periods. The memory
scope reached its cap in all three runs. The sampled scopes for runs 2 and 3
showed no OOM kill. Stored token totals matched stored call counts, and
stored delivery positions matched the new calls. Reconciliation against
client receipts failed in each run, with extra committed calls and one extra
work pair in run 2. The observer recorded delivery errors without a specific
cause, so it cannot divide them among admission, timeouts and write locks.
The backup in each run was interrupted at shutdown before verification.
The three-million-call trend run was skipped after the one-million-call
failures. Nine-million-call throughput and mixed load remain unmeasured.

### Routine-rate ingestion

A separate ten-minute trial started from the same one-million-call seed and
sent 694 calls in 12 uneven bursts of 43–69 calls across the eight sender
identities. The trial isolated ingestion and did not run work submissions,
scorecards or backup. The hub acknowledged all 694 calls (1.158 calls/s).
All 12 batches succeeded. The slowest took 0.224 seconds. The ledger and
receipt counts agreed, with 1,000,694 calls, 12,008,328 fresh tokens,
3,002,082 cache-read tokens, zero cache-write tokens and 5,003,470 output
tokens. Peak memory was 67.8 MB for the scope and 42.3 MB for the process.
The highest sampled WAL size was 0.412 MB.

The hub wrote 121,835,520 bytes during the sample, or 175,556 bytes per
acknowledged call. At 100,000 calls/day and the same burst distribution, the
projection is **17.56 GB of host writes per day** before backups and
retention work. The projected **live SQLite file at 90 days is 19.50 GB**,
using measured stored bytes per call and allowing 34 MB for the fixed work
fixture. This file size excludes WAL and backups. The trial does not locate
the extra writes among journal activity, page rewrites and filesystem
behavior. The SQLite trials sampled 14.29 GB of cumulative process writes
including seeding, used up to 2.72 GB of scratch extents and had at least
93.29 GB free.

## When to revisit

- **Add DuckDB as a read-only companion** over an exported copy when people need ad-hoc
  totals across more than about 10 million calls and 30-second scans are too slow. The
  scorecard is unaffected.
- **Consider ClickHouse** at several million calls a day, hundreds of millions retained,
  or many simultaneous readers. Deletion keeps this design far below that.

These thresholds extrapolate from the measurement; they are not tested limits.

## Consequences

- **Disk needs a retention rule.** Raw calls are kept for at least 90 days, and longer while a
  job can still claim them. TD-002 section 9 says when they go. Scorecard totals stay
  indefinitely.
- The merged layout would need 19.5 GB for nine million calls, at 2,162 bytes each, and 176 GB
  with backups.
- Only the server process writes. The file stays on a local disk, never a network share.
- PRD FR-28 governs the optional self-hosted destination.
  FR-27 continues to govern the Databricks one.

## Sources

[ClickHouse sizing](https://clickhouse.com/docs/guides/sizing-and-hardware-recommendations),
[ClickHouse small-memory tips](https://clickhouse.com/docs/operations/tips),
[ReplacingMergeTree](https://clickhouse.com/docs/guides/replacing-merge-tree),
[DuckDB concurrency](https://duckdb.org/docs/2.0/connect/concurrency),
[DuckDB client-server protocol](https://duckdb.org/quack/). Read 2026-12-12.
