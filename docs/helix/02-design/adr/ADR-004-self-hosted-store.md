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

The tests so far wrote, read and backed up mostly one at a time. The mixed-load test below
is what could still overturn this choice.

## Mixed-load test

Run before any real data, on a real disk with invented rows, inside the planned limits of
512 MB of memory and half a core. Start with 9 million calls, 20,000 jobs and their reviews.
For 30 minutes, at the same time:

- eight senders post full 500-call batches as fast as they are accepted;
- Dispatcher posts 50 jobs and reviews a minute;
- a 30-day scorecard covering 5,000 jobs is requested every 5 seconds;
- one backup and one round of settling and deletion run.

| Must hold | Limit |
|---|---|
| Calls accepted | At least 250 a second, so 9 million can be resent within 10 hours |
| Slowest 1% of batches | Under 5 seconds |
| Slowest 5% of scorecards | Under 2 seconds |
| Memory; write-ahead log | Under 512 MB; under 1 GB |
| Totals afterwards | Exact; backup passes its check; no request lost to a locked database |

If a limit fails and one round of fixes does not cure it, this ADR reopens and DuckDB runs
the same test. The numbers are chosen for this design, not taken from measurements.

### Seed construction and write amplification

The first full-size seed was stopped before the measured HTTP workload began.
The process had completed at least 3.5 million calls and written 101.42 GB by
`/proc/<pid>/io`, while the SQLite file occupied 8.20 GB. The operator observed
35% full I/O stall on the shared machine. The temporary ledger was removed.

An idle-I/O replay of the original incremental seed used the same schema and
fixture distribution. The work-only setup wrote 42.97 MB, excluded below.

| Seeded calls | Total write bytes from calls | Write bytes per call in the interval |
|---:|---:|---:|
| 500,000 | 5.63 GB | 11,268 |
| 1,000,000 | 16.67 GB | 22,070 |
| 2,000,000 | 44.81 GB | 28,138 |

Stored bytes per call stayed near 2.16 KB as writes per call increased. The
incremental loader repeatedly updated indexes with SHA-256 keys beyond its
256 MiB SQLite page cache on copy-on-write storage. The observations and
SQLite page audit support that explanation, but this run did not isolate
cache misses from filesystem write amplification. These counters describe
fixture preparation. The large-ledger hub counters in the timed runs measure
the operational write cost separately.

The revised disposable seed used idle-class I/O, a 3 GiB page cache, key-ordered
inserts within 50,000-call transactions, and built secondary indexes after the
rows. A 50,000-call comparison matched the hub-made SQLite schema and table
contents, excluding the wall-clock machine sync timestamps. It matched 50,000
raw calls, winners, and revisions, 50,112 observations, 100 receipts, one
position, and 112 jobs and reviews. At one million calls the revised seed took
81.05 seconds, wrote 3.70 GB, and occupied 2.13 GB. The linear projections of
12.16 minutes and 33.34 GB written for nine million calls were below the
45-minute and 100 GB seed guardrails. These changes apply only to disposable seed
construction. The measured hub opens the regular schema with its normal
durability and indexes.

### Full-size qualification status

This work used an AMD Ryzen 7 4800H with 8 physical cores and 16 hardware
threads, 62.2 GiB of RAM, SQLite 3.54.1, and compressed Btrfs on encrypted
NVMe. Other host workloads remained active during seed preparation. The
500,000-call audit sampled a 1/5/15-minute system load of 4.35/3.46/2.76 and
about 34.5 GB of available RAM. The full-size bulk attempt began with
96.65 GB free. The approved scratch limits were 48 GB peak and at least
40 GB free. The timed server scope would have used half a core and 512 MB.

The nine-million-call bulk seed did not finish. A sample approximately
39 minutes after launch showed a 10.30 GB SQLite file, 54.76 GB written by
the seed process, and 85.01 GB free. The process exited with status 1 by
45 minutes 31 seconds after launch without a completed template. The
parent discarded the child's final diagnostic in this attempt, so the exact
failure and last write counter are unavailable. Subsequent invocations
preserve that diagnostic. The projected 12.16-minute seed was insufficient
to qualify full-size preparation. Both aborted scratch databases were removed.

| ADR-004 criterion | Run 1 | Run 2 | Run 3 |
|---|---|---|---|
| At least 250 accepted calls/s | Unmeasured | Unmeasured | Unmeasured |
| Batch p99 under 5 seconds | Unmeasured | Unmeasured | Unmeasured |
| Scorecard p95 under 2 seconds | Unmeasured | Unmeasured | Unmeasured |
| Memory under 512 MB | Unmeasured | Unmeasured | Unmeasured |
| WAL under 1 GB | Unmeasured | Unmeasured | Unmeasured |
| Exact totals, backup check, no database-lock loss | Unmeasured | Unmeasured | Unmeasured |
| Hub write bytes per accepted call before backup | Unmeasured | Unmeasured | Unmeasured |

The 250 calls/s requirement at nine million calls remains unverified. The
28.14 KB per call in the last incremental-seed interval was a preparation
cost. It cannot be used as a measured write rate for a 100,000-call day or
a resend at 250 calls/s. The harness samples the timed hub's process I/O
counters separately so it can provide that rate once a timed run starts.
Settling and deletion remain part of slice 3.

## When to revisit

- **Add DuckDB as a read-only companion** over an exported copy when people need ad-hoc
  totals across more than about 10 million calls and 30-second scans are too slow. The
  scorecard is unaffected.
- **Consider ClickHouse** at several million calls a day, hundreds of millions retained,
  or many simultaneous readers. The 90-day rule
  keeps this design far below that.

These thresholds extrapolate from the measurement; they are not tested limits.

## Consequences

- **Disk needs a retention rule.** A million calls take about 1.04 GB, so 100,000 calls a
  day is about 38 GB a year for the live ledger alone, and about 343 GB with backups.
  Delete raw calls after 90 days under the TD-002 settling rules and keep scorecard totals indefinitely. The budget is
  the live file, seven backups, one more being written, and 1 GB for the write-ahead log:

  | Calls a day | Live, 90 days | Total budget |
  |---:|---:|---:|
  | 20,000 | 1.9 GB | 18 GB |
  | 50,000 | 4.7 GB | 43 GB |
  | 100,000 | 9.4 GB | 85 GB |

  The slice 1f seed audit measured the current hub schema with 20,000 jobs, reviews,
  and linked sessions. Seed preparation used invented calls on the same real disk.

  | Seeded calls | SQLite file | Increment per call after subtracting the work-only seed |
  |---:|---:|---:|
  | 0 | 34.42 MB | — |
  | 50,000 | 142.40 MB | 2,159.66 bytes |
  | 500,000 | 1,115.58 MB | 2,162.32 bytes |

  The 500,000 calls added 1,081.16 MB, including 557.27 MB of indexes and
  523.89 MB of tables. The largest call table allocations were observations
  (228.13 MB above the work-only seed), canonical winner rows (136.88 MB),
  raw calls (85.55 MB), and hub revisions (73.33 MB). Observation JSON
  accounted for 113.50 MB. Jobs and reviews and their own indexes accounted
  for 12.82 MB of the unchanged work-only seed. SQLite reported no freelist
  pages. Unused space within allocated pages grew by 89.94 MB and is already
  included in the page totals.

  The call footprint stayed near 2.16 KB from 50,000 to 500,000 calls. That
  projects about 19.5 GB for a nine-million-call ledger and about 39 GB for
  that ledger and one online backup, before WAL and ingestion growth. The
  older 9.4 GB estimate and 85 GB total in the table above use the earlier
  1.04 KB per call figure. Applying the same nine-copy budget to the current
  estimate gives about 176.5 GB including the 1 GB WAL allowance.

  This excludes the disk guard's 5 GB and a replaced file kept after a restore. More than
  half of each call's space is the `observations` copy, which is the first thing to trim if
  the host trial is tight on disk.
- Only the server process writes. The file stays on a local disk, never a network share.
- PRD FR-28 governs the optional self-hosted destination.
  FR-27 continues to govern the Databricks one.

## Sources

[ClickHouse sizing](https://clickhouse.com/docs/guides/sizing-and-hardware-recommendations),
[ClickHouse small-memory tips](https://clickhouse.com/docs/operations/tips),
[ReplacingMergeTree](https://clickhouse.com/docs/guides/replacing-merge-tree),
[DuckDB concurrency](https://duckdb.org/docs/2.0/connect/concurrency),
[DuckDB client-server protocol](https://duckdb.org/quack/). Read 2026-12-12.
