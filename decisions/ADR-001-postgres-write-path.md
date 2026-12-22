# ADR-001: Write to PostgreSQL from foreachBatch in one transaction, with upserts

- **Status:** Accepted
- **Date:** 2026-12-21
- **Decision owner:** michael-boakye

## Context

The streaming job must land raw events and a per-category scoreboard in
PostgreSQL, and Nana's first rule is that nothing is counted twice. Spark can
re-run a micro-batch after a crash (the checkpoint records what was planned, and
a batch that was in flight when the job died is replayed), and the feed itself
re-sends files and reuses event ids. So the write path has to be safe to repeat,
not just correct on the first attempt.

Spark's built-in JDBC writer can only append or overwrite. It cannot express
`INSERT ... ON CONFLICT`, and it opens one connection per partition, so it cannot
put the raw rows and the scoreboard in a single transaction.

## Decision

Write each micro-batch from `foreachBatch` with `psycopg`, on one connection and
in one transaction: insert raw events with `ON CONFLICT DO NOTHING` on
`(event_id, row_hash)`, quarantine rejected rows, recompute the scoreboard minutes
the batch touched from `raw_events` and overwrite them, and record the batch in
`ingest_batches`. The transaction commits or rolls back as a whole.

## Alternatives considered

### Alternative A: Spark JDBC `append`

- **How it would work:** `df.write.jdbc(..., mode="append")` for raw events, a
  second write for the scoreboard.
- **Why it is attractive:** no driver-side code, fully distributed, the simplest
  to read.
- **Why rejected:** a repeated batch or a re-uploaded file hits the primary key
  and fails the whole batch, or, with no key, inserts the rows twice. It also
  cannot make the raw write and the scoreboard write succeed or fail together.

### Alternative B: JDBC write to a staging table, then one `INSERT ... SELECT ... ON CONFLICT`

- **How it would work:** executors append the batch to a staging table in
  parallel; one SQL statement merges it into `raw_events`.
- **Why it is attractive:** the heavy write stays distributed, and the merge is
  still idempotent.
- **Why rejected (for now):** the staging write and the merge are separate
  transactions, so a crash between them leaves rows in staging that the replayed
  batch must clean up first. That is another failure state to document and
  rehearse. At today's volume (about 26 rows per second in the 3-minute
  development run) the parallel write buys nothing.

### Alternative C: Stateful streaming aggregation for the scoreboard

- **How it would work:** a windowed `groupBy` with a watermark, written out in
  update mode, with the running counts held in Spark's checkpoint.
- **Why it is attractive:** it is the textbook streaming design, and it avoids
  rereading the raw table.
- **Why rejected:** the counts live in checkpoint state, outside PostgreSQL. A
  replayed batch or a re-sent file is counted again unless it is removed
  upstream, and any change to the aggregation breaks the checkpoint (Drill 2).
  Recomputing from the raw table keeps the scoreboard a pure function of data
  that is already deduplicated.

## Consequences

- **What this buys:** a repeated batch changes nothing, because both the raw
  insert and the scoreboard overwrite are idempotent. Raw rows and scoreboard
  can never disagree after a commit. A scoreboard change needs no checkpoint
  reset: rebuild it from `raw_events`.
- **What this costs:** the batch is collected onto the driver, so write
  throughput is limited by one Python process and one database connection, not by
  the executors. Each batch rereads the raw rows of the minutes it touched. Both
  costs are expected to be negligible at today's rate and are to be measured at
  tripling and under a flash sale in the load test.
- **What it costs the client if I am wrong:** if the driver cannot keep up, the
  scoreboard falls behind the 30-second target and the freshness alert fires. The
  figures stay correct, only late. If a reused event id turns out to be one real
  event with a damaged copy, the scoreboard would count it twice; that is listed
  under "could not verify" in `data_findings.md`.
- **What would make me revisit this:** the load test showing the driver or the
  single connection as the limit at a rate below the flash-sale ceiling (then
  Alternative B), or the scoreboard refresh time growing with table size.

## What this survives

Measured, on 2 CPUs and 4 GiB:

- **A repeated batch:** a batch killed before its commit and one killed after it were both
  run again on restart and stored exactly once (`evidence/scratch/rehearsal_drill1.txt`, my own
  rehearsals, not instructor drills). Details of why this is safe: ADR-005.
- **A re-uploaded afternoon:** 199 files, 15,899 rows re-sent into the live pipeline changed
  no table (`evidence/production/replay_proof.txt`).
- **The driver-collect cost named above is real but not the first limit.** With the folder on
  a fast disk the job held the 30-second promise to 1,280 events per second and broke at
  2,560, where write time per batch (a median of 4.4 s for about 16,000 rows) and the
  per-cycle overhead both grew (`latency_report.md`). On the Windows shared drive the limit
  came first from listing the folder, not from the write (ADR-004).
- **Not tested:** whether the staging-table alternative (Alternative B) would have raised
  that 1,280 limit; I did not build it.
