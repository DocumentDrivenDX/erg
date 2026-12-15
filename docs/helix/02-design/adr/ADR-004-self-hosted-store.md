---
ddx:
  id: erg.adr.004
  status: superseded
  links: [prd, erg.architecture, erg.central-delivery, erg.adr.003, erg.adr.005]
---
# ADR-004: SQLite as the store for a self-hosted erg server

## Current disposition — 2026-12-14

Superseded for the hub's `calls` storage engine and memory envelope by
[ADR-005](ADR-005-clickhouse-hybrid-hub-store.md) (owner decision, item 103).
Load run 5 on the 9M-call SQLite layout failed the 100 calls/s release gate
(WAL reached 461.1 MB against a 256 MiB cap, 33.3 KB/call pre-backup disk
writes, OOM kill at 979.7 s of 1,800 s under the 512 MB cap). The hub now uses
a ClickHouse hybrid (ClickHouse `ReplacingMergeTree` for `calls` + a tiny local
SQLite `meta.db` for ACID receipts, work, and closing metadata) under a 1.5 GB
combined memory cap. The CONTRACT-006 wire contract, Databricks separation,
zero-dependency Python runtime (ADR-003), and release-gate latency/exactness
bars from ADR-004 remain in force. The original decision below is retained as
history.

## Context

The owner wants erg to run a central server on one small, always-on Linux computer
("the host"), without Databricks. The host also runs another service that must not be
disturbed. About eight computers send; one person and one bot read; load is tens of
thousands of model calls a day at most. [TD-002](../technical-designs/TD-002-self-hosted-server.md)
holds the design. This ADR chooses the store.

## Decision

Accepted by the owner on 2026-12-12, first the engine and later that day the storage layout.

1. Use **SQLite**, one file, written by one erg process. Do not add DuckDB or ClickHouse, and
   do not build a second database backend. SQLite adds nothing to install, so ADR-003's
   dependency-free runtime stands.
2. Do not use the local ledger's tables on the server. Keep one narrow row per call and
   totals per session, as in
   [TD-002 section 9](../technical-designs/TD-002-self-hosted-server.md#9-storage-layout).
3. Handle one batch at a time, and keep connections free for scorecards and work.
4. Keep the wire contract. Databricks remains a separate, unchanged destination. The two share
   CONTRACT-006's wire format, not a storage plug-in interface.
5. Design for 100 calls a second, and pass the [release gate](#release-gate) before real data.

## Why not the local ledger's tables

The first version stored usage in an ordinary erg ledger. It was merged, measured and replaced.

Profiling it at one million calls found four faults:

- **Too many random index pages.** A call is stored four times. Seven indexes on long random
  keys make 94–95% of the journal bytes: 75 KB per call in 500-call batches, 118 KB in
  50-call batches. The `llm` and `call_winner_rows` tables and their indexes take about half
  the CPU, and commit and checkpoint a third. Dropping any one index saves at most 8%.
- **One scorecard query has no index.** For each linked call, `_attributed_copies` reads every
  call of that agent: 96 s for 20 jobs with 1,000 calls. A 5,000-job scorecard would take
  hours with no load. An index on `(tool, uid)` cuts it to 15.6 CPU seconds.
- **Connections ran out.** Eight senders held all eight places, and everything else was closed
  without a reply.
- **Default SQLite settings.** Every request opens a connection with a 2 MB cache and
  checkpoints almost every batch. Better settings still leave over 100 KB written per call.

## Evidence for the layout

A throwaway version ran with one million invented calls and 20,000 jobs over loopback HTTPS.
The server and its database had half a core and 512 MB. Eight computers sent 500-call batches.

| On a real disk | Ledger tables | New layout, SQLite | New layout, PostgreSQL 18.7 |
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
- **That the two databases are equally fast.** Three short runs on a shared computer overlap,
  which proves neither a difference nor equality. SQLite is chosen because it is fast enough
  and has fewer parts to install, back up and upgrade, and PostgreSQL would need a driver that
  ADR-003 does not allow.
- **That grouped commits are useless on disk.** They did not help in one short trial in memory,
  and 100 calls/s does not need them. They are left out.
- **Quiet conditions.** Other programs ran, including a leftover scan of ours on one core.
- **The full rules.** The trial matched the merged scorecard on 603 sequences, apart from
  differences of $0.000001 from rounding. It used shorter keys than the built version.

Disk bytes come from the device counter and include some from other programs. The per-process
`write_bytes` figures elsewhere in this ADR may be too high: on this kernel and file system,
one test counted 78 KB for each 4 KB page written.

### The built version

`scripts/measure-hub-load.py --speed` runs 2.7 million invented calls and 20,000 jobs on a real
disk, with half a core and 512 MB. Eight computers send 50-call batches, and a 5,000-job
scorecard is read once a minute. One run each on 2026-12-12, on a shared computer:

| | Throwaway version | Built, 10 calls/s for 10 min | Built, 50 calls/s for 5 min |
|---|---:|---:|---:|
| Batch p99 | 0.20 s; 0.05 s in the burst | 0.56 s | 1.19 s |
| Scorecard, slowest | 0.31 s | 0.49 s | 1.21 s |
| Refused | 0 | 0 | 0 |
| Peak memory | 333 MB | 246 MB | 313 MB |
| Processor, share of the half core | 2%; 5% in the burst | 2% | 7% |
| File before the load | 305 MB | 465 MB | 465 MB |

Totals were exact after each run. The file is larger because keys and digests are stored in
full. The built version was slower, while using little of its processor share. Other programs
kept the computer busier during its runs, and how much of the difference that explains was not
isolated. This is not the release gate.

## Target and size

The real load averages under one call a second. The only heavy case is a full resend, so the
target is **100 calls a second**. At that rate, resending nine million calls takes about
25 hours. The 250 calls/s results are information only.

The built version stores 172 bytes a call: 1.55 GB for nine million calls, and about 15 GB with
eight backup copies and the journal. Deleted calls will leave a key of about 50 bytes for good.
That is 0.5 GB a year at 30,000 calls a day and 1.8 GB at 100,000, before backups. The figures
for nine million calls and for deleted calls are estimates; the gate measures them.

## Comparison of engines

| | SQLite | DuckDB | ClickHouse |
|---|---|---|---|
| Runs as | Library in Python | 66 MB library in our process | Separate server to run and tune |
| Memory | 43 MB peak (measured) | 612 MB peak with a 512 MB engine limit (measured) | Vendor guide: at least 8 GB in total; as little as 2 GB with tuning and slow ingest |
| Disk for 1M calls | 1,042 MB, the local ledger's tables | 538 MB, two tables and few indexes | Not measured; expected smallest |
| Write while reading | One writer, many readers, including other processes | Fine within one process; a second process needs its newer client-server protocol | Built for it |
| Retry without duplicates | Primary key and upsert in one transaction | Same | `ReplacingMergeTree` removes duplicates eventually; reads need `FINAL` |
| Upgrade | Comes with Python | Pin and test a fast-moving package and its file format | Server upgrades and config |
| Backup | Built-in online copy: 1 GB in 1.2 s (in memory) | Checkpoint and copy, or export | `BACKUP` plus its own config |
| Delta `MERGE` | `INSERT … ON CONFLICT DO UPDATE`; reducer already in `central/erg_central/canonical.py` | Same shape | No direct match |

### Measurement

A throwaway script wrote invented calls in batches of 500 on a 16-thread Ryzen 7 4800H
laptop, with SQLite 3.54.1 and DuckDB 2.0.1. SQLite used erg's real `store.ingest`.
It shows the engines, not the server's present
tables. DuckDB used set-based upserts into two equivalent tables, so this is a check of fitness
and not a like-for-like race. ClickHouse was not run.

| | SQLite | DuckDB |
|---|---:|---:|
| 1M calls, memory-backed disk | 5,366 calls/s | 4,675 calls/s |
| 50,000 calls, real disk | 1,291 calls/s | 3,698 calls/s |
| Slowest batch while reading, real disk | 756 ms | 434 ms |
| Deduplicated 30-day total, 1M calls | 3.2 s | 1.1 s |
| Usage for 1,000 linked sessions (20,046 calls) | 0.39 s | not run |
| Resending a batch changes totals | no | no |

The scorecard looks up linked sessions by index, so it avoids the full scan where DuckDB wins.
The host itself has not been measured.

## Release gate

One gate, passed before real data. It needs a real disk, the settings in TD-002 section 9, half
a core, 512 MB and a seed of nine million calls and 20,000 jobs.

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

## Earlier runs on the ledger tables

These runs stand as the record that the first layout did not fit. Each had half a core and
512 MB. Details are in this file's history before 2026-12-12.

| Run | Result |
|---|---|
| Preparing nine million calls | Failed twice, after 101 GB and 55 GB of counted writes |
| One million calls, three mixed runs of 180 s at full speed | 72–194 calls/s; batch p99 and all 108 scorecards failed |
| One million calls, 1.16 calls/s, batches only | All 12 batches accepted, slowest 0.224 s; 2,162 bytes stored a call |
| 2.7 million calls with the missing index and admission fixed, 10 calls/s | Batch p99 8.6 s; 30-day scorecard 27–44 s; file 7.36 GB |
| The same at 1 call/s | Slowest of 12 batches 4.5 s; 30-day scorecard 24–33 s |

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
- Only the server process writes. The file stays on a local disk, never a network share.
- PRD FR-28 governs the optional self-hosted destination.
  FR-27 continues to govern the Databricks one.

## Sources

[ClickHouse sizing](https://clickhouse.com/docs/guides/sizing-and-hardware-recommendations),
[ClickHouse small-memory tips](https://clickhouse.com/docs/operations/tips),
[ReplacingMergeTree](https://clickhouse.com/docs/guides/replacing-merge-tree),
[DuckDB concurrency](https://duckdb.org/docs/2.0/connect/concurrency),
[DuckDB client-server protocol](https://duckdb.org/quack/). Read 2026-12-12.
