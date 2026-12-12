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

1. **Keep SQLite.** On the same layout PostgreSQL wrote less to disk but was no faster
   beyond run-to-run noise, used more memory and added parts to run.
2. **Stop using the local ledger's tables on the server.** Keep one narrow row per call and
   usage totals per session, updated in the same commit.
   [TD-002 section 9](../technical-designs/TD-002-self-hosted-server.md#9-proposed-storage-layout)
   has the layout.
3. **Handle one batch at a time**, and keep free connections for scorecards and work.
4. **Keep the wire contract.** It is not the cause.
5. **Change the targets**, as below.

### What was wrong

Four separate faults, found by profiling the merged code at one million calls:

- **Too many random index pages.** A call is stored four times, and seven indexes on long
  random keys make 94–95% of the journal bytes. PostgreSQL does pay for this layout too: the
  same tables and indexes cost it 28–34 KB of journal per call, against 4–6 KB for the new one.
- **The scorecard has no index for one of its queries.** For each linked call,
  `_attributed_copies` searches by agent and call ID, but the only such index is partial and
  the query's `OR` rules it out. SQLite reads every call of that agent: 0.09 s per call, 96 s
  for 20 jobs with 1,000 calls. The 5,000-job scorecard would take hours with no load at all.
  An index on `(tool, uid)` cuts it to 15.6 CPU seconds, still far over the limit.
- **Connections run out.** Eight senders hold all eight places, so the server closes every
  other connection without a reply. This hits scorecards and work alike.
- **Default SQLite settings.** Each request opens a connection with a 2 MB cache, spills to
  temporary files and checkpoints after almost every batch. Better settings cut logical
  writes by about 60% and CPU by a quarter, but leave over 100 KB per call.

Share of the cost in the merged code, one sender, no CPU limit:

| Step | CPU, 500-call batch | CPU, 50-call batch |
|---|---:|---:|
| Parse, check and hash the batch | 11% | 8% |
| `llm` table, its indexes and triggers | 35% | 25% |
| `call_winner_rows` and its indexes | 13% | 14% |
| `observations` and its indexes | 4% | 3% |
| `hub_revisions`, lookup and write | 5% | 3% |
| Commit, checkpoint, receipt and position | 29% | 33% |
| Open and close the connection | 1% | 11% |
| Total per call | 1,223 µs | 1,750 µs |

Rounded; the few percent missing are small steps. HTTP, TLS and threads are outside this
table. They cost roughly 100 µs per call in a server that checked batches and stored nothing.

| Journal bytes per call | 500-call batch | 50-call batch |
|---|---:|---:|
| `llm_eligible_winner` | 19,345 | 28,023 |
| `call_winner_order` | 16,760 | 23,642 |
| `call_winner_rows` primary key | 8,072 | 8,425 |
| `llm_eligible_session` | 7,448 | 18,883 |
| `hub_calls_by_session` | 7,446 | 18,870 |
| `hub_revisions` primary key | 6,306 | 6,221 |
| `observations` primary key | 6,224 | 6,565 |
| All tables and the other indexes | about 3,300 | about 7,200 |

The checkpoint then writes most of these pages again. Dropping any one index saved at most
8% of CPU, so trimming indexes does not rescue the layout.

### Measurements

One million invented calls, 20,000 jobs, real HTTPS on loopback, half a core and 512 MB for
the server **and** its database, eight senders with 500-call batches, 50 job-and-review pairs
a minute and a 5,000-job scorecard every five seconds. Compressed Btrfs on NVMe. Commits were
durable on both. Full-speed trials lasted 60 seconds and ran three times; 250-a-second trials
ran once. No backup ran during them.

| | Merged code | New layout, SQLite | New layout, PostgreSQL 18.7 |
|---|---:|---:|---:|
| Calls/s, eight senders at full speed | 72–194 (earlier) | 1,308–1,692 | 1,483–1,667 |
| Batch p99 at full speed | failed | 3.6 s; failed; 9.3 s | 8.0 s; 3.0 s; 7.2 s |
| Scorecard p95 at full speed | none answered | 0.93–0.98 s | 1.16–1.36 s |
| Batch p99 at 250 calls/s | not reached | 0.93 s | 1.08 s |
| Scorecard p95 at 250 calls/s | not reached | 0.53 s | 0.77 s |
| Work p95 at 250 calls/s | not reached | 0.29 s | 0.16 s |
| Server CPU per call, full speed | 1.1–1.8 ms (in memory) | 0.28–0.31 ms | 0.28–0.31 ms |
| Disk bytes per call, 500-call batches | 235 KB | 15–18 KB | 2.5–3.2 KB |
| Disk bytes per call, 50-call batches | 281 KB | 16–28 KB | 13 KB |
| Stored bytes per call | 2,540 | 110 | 211 |
| Peak memory, cgroup | 512 MB (earlier) | 275–286 MB | 384–405 MB |

- **"Disk bytes"** are the block device's own counter, so they include a little from other
  programs. Merged-code figures are from one sender. PostgreSQL's low figure for 500-call
  batches leans on late checkpoints; its 50-call figure includes the checkpoint.
- **The SQLite trial at 250 calls/s checkpointed every second** in a second thread, not at
  64 MB as TD-002 proposes. It wrote 39 KB per call to disk, and PostgreSQL 21 KB.
- **Stored bytes** count call rows and their indexes after a bulk build. Call IDs were hashed,
  as real ones are, which is why the merged figure is above the 2,162 recorded below.
- **The stalls at full speed came with both databases.** In SQLite run 2, four batches
  failed. The shared disk is part of it. Moving SQLite's checkpoint to a second thread did not
  clearly help: 1,063 calls/s and 5.7 s. Nothing failed at 250 calls/s.
- **Every scorecard returned matched** the expected totals. Stored calls matched their totals
  in every new-layout run.
- **Commit grouping did not help.** In memory, up to eight batches per commit gave
  1,350 calls/s, against 1,625 without grouping and 1,950 handling one batch at a time.
- **Nine million calls**, in memory: 1,725 calls/s at full speed; at 250 a second, batch p99
  0.57 s and scorecard p95 0.65 s. The file was 1.03 GB.
- **DuckDB was not tried.** The bottleneck was small indexed writes, which is not its strength.

**The Linux `write_bytes` counter can mislead here.** On kernel 7.3 with Btrfs, 1,000 random
4 KB writes to a cached file were counted as 78 KB each, while the device wrote 4.5 KB. Other
file states counted correctly. The per-process figures elsewhere in this ADR may be too high.
The device figure above confirms that the merged code's write cost is real all the same.

### The results are the same

A throwaway version of the new layout was compared with the merged store and scorecard on the
golden fixture and on random sequences: repeats, corrections, resyncs, copies on several
computers, conflicting parents, shared sessions and unknown tokens. Receipts, refusals and
scorecards matched in all 603 sequences on SQLite and 203 on PostgreSQL. The one difference:
some dollar amounts differed by 0.000001, because totals are added before rounding.
`codex-auto-review` prices and the settling rule were not part of it.

### Running each one on a small home server

| | SQLite | PostgreSQL |
|---|---|---|
| Parts | One process, one file | Server of about ten processes, a role, a socket, a data folder, plus ours |
| Install | Nothing | A system package, or 50 MB of programs, and a Python driver. A driver breaks ADR-003's dependency-free runtime |
| Memory | 120–150 MB for the hub, with a 64 MB cache | 60–75 MB for the hub plus about 150 MB for the database |
| Backup, 1M calls | Built-in copy and full check: 3.1 s, 127 MB | `pg_dump`: 4.2 s, 45 MB |
| Restore | Replace one file | `pg_restore` into a new database: 2.4 s, with roles and settings to recreate |
| Upgrade | Comes with Python | Minor updates need a restart; a major version needs `pg_upgrade` or dump and restore |
| Delete one day, 86,399 calls | 0.5 s | 0.1 s |

PostgreSQL's dump and restore were timed in memory, SQLite's backup on disk.

### Reasonable targets

Ten computers and 100,000 calls a day average 1.2 calls a second. Even if the day's work falls
in two hours, that is 14. Only a full resend needs more: nine million calls at 100 a second
take 25 hours, which is fine for a rare repair.

| Must hold | Old | Proposed |
|---|---|---|
| Calls accepted | 250/s | 100/s sustained, with everything else below |
| Slowest 1% of batches | 5 s | 5 s at 100/s; at full speed, slow down but lose nothing |
| Slowest 5% of scorecards | 2 s | 2 s |
| CPU and memory | Half a core, 512 MB | Same; at 250 calls/s the limit was hit in about a fifth of periods |
| Disk writes | none | Under 50 KB per call in 50-call batches |

At 100,000 calls a day the new layout writes roughly 2–3 GB a day, against 28 GB now. Ninety
days take about 1.1 GB, and the live file, eight backup copies and 1 GB of journal about
11 GB, against 176 GB in the table below. The write figure is measured at one million calls
and will grow somewhat with the file.

### When PostgreSQL would be right

If several programs or computers must write at once, if people need direct SQL access over the
network, or if the host already runs a maintained PostgreSQL. The new layout uses no
SQLite-only feature, so moving later means changing the store module and not the design.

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

### PostgreSQL comparison attempt

The disposable PostgreSQL 18.6 instance used a private Unix socket, no TCP
listener, half a core and 512 MB. The comparison imported the synthetic
one-million-call SQLite seed with corresponding columns, keys and indexes.
The first import stopped on an identifier that PostgreSQL required to be
quoted. Its final write counter was unavailable. The retry imported the
rows and rebuilt the indexes, but the shared write-budget guard shut it
down during the seed checkpoint before the database size, timed 500-call
inserts or scorecard query could be measured. Scratch usage on the retry
peaked at 5.66 GB including the SQLite seed, with at least 91.49 GB free.
The PostgreSQL counters sum process writes and may overlap when a parent
reaps a worker. The exact cumulative writes for both attempts are
unmeasured. The comparison was stopped there and both clusters were
removed. PostgreSQL bytes per accepted call, database size, insert rate
and scorecard latency remain unmeasured.

SQLite remains a candidate for routine single-server ingestion. The
mixed-load results leave the design unqualified for full-rate resends or
simultaneous scorecards and backup. Attribute failures and verify client
reconciliation under mixed load before accepting that workload. A direct
SQL comparison alone would leave the hub's HTTP admission and receipt
behavior untested.

## When to revisit

- **Add DuckDB as a read-only companion** over an exported copy when people need ad-hoc
  totals across more than about 10 million calls and 30-second scans are too slow. The
  scorecard is unaffected.
- **Consider ClickHouse** at several million calls a day, hundreds of millions retained,
  or many simultaneous readers. The 90-day rule
  keeps this design far below that.

These thresholds extrapolate from the measurement; they are not tested limits.

## Consequences

- **Disk needs a retention rule.** Delete raw calls after 90 days under the TD-002
  settling rules and keep scorecard totals indefinitely. The projections below
  use the current schema's measured 2,162 bytes per call, plus 34 MB for the
  work-only fixture. The budget is the live file, seven backups, one more
  being written, and 1 GB for the write-ahead log:

  | Calls a day | Live, 90 days | Total budget |
  |---:|---:|---:|
  | 20,000 | 3.93 GB | 36.34 GB |
  | 50,000 | 9.76 GB | 88.88 GB |
  | 100,000 | 19.50 GB | 176.46 GB |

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
  earlier sizing trial projected 9.4 GB live and 85 GB with backups using
  1.04 KB per call and a smaller schema.

  This excludes the disk guard's 5 GB and a replaced file kept after a restore.
  The current schema spends about 1,115 bytes per call in indexes and 1,048
  bytes per call in tables. Candidate reductions, estimated independently and
  untested:

  - Store binary digests. Packing four 64-character digest fields and the two
    primary-key index copies into 32 bytes each saves about 192 bytes per call
    before page effects, or 1.73 GB at nine million calls. Binary UUIDs save
    another 20 bytes per stored UUID occurrence where the original wire ID can
    be reconstructed.
  - Check whether one session index can serve both lookups. The full hub index
    and the eligibility-filtered session index have the same key columns.
    Removing one would recover about 100 bytes per call in this fixture, or
    0.90 GB at nine million calls. Verify query plans and ensure usage with
    missing tokens still appears in the appropriate scorecard counts.
  - A winner row could reference its source row. The existing winner table
    costs about 274 bytes per call (2.46 GB at nine million) before its indexes.
    A narrower table would recover part of that space after allowing for the
    reference, and a lookup would replace some covering reads.
  - Time-ordered internal keys could reduce random page writes while keeping
    the stable external keys in a unique lookup. The one-million-call seed
    wrote about 3.7 KB per call with bulk ordering, deferred indexes and a
    larger cache, versus 16.7 KB with incremental seeding. That 78% combined
    reduction gives no isolated estimate for key ordering or steady-state
    savings.
- Only the server process writes. The file stays on a local disk, never a network share.
- PRD FR-28 governs the optional self-hosted destination.
  FR-27 continues to govern the Databricks one.

## Sources

[ClickHouse sizing](https://clickhouse.com/docs/guides/sizing-and-hardware-recommendations),
[ClickHouse small-memory tips](https://clickhouse.com/docs/operations/tips),
[ReplacingMergeTree](https://clickhouse.com/docs/guides/replacing-merge-tree),
[DuckDB concurrency](https://duckdb.org/docs/2.0/connect/concurrency),
[DuckDB client-server protocol](https://duckdb.org/quack/). Read 2026-12-12.
