# ADR-007: The folder can be swapped for a queue with a small change to the job; do not swap yet

- **Status:** Accepted
- **Date:** 2026-12-22
- **Decision owner:** michael-boakye

## Context

Nana has been burned by work redone from scratch and wants to know what swapping the folder
feed for a message queue would really cost. This is the optional stretch. I built the swap
and tested it, so the answer below is measured, not argued.

What was tested: a single-node Redpanda broker (the `kafka` profile in the compose file),
a topic `shopper-events` with **3 partitions and 1 replica**, and the 60-file development feed
(4,718 rows) published by `scripts/publish_folder_to_topic.py` as one message per CSV line, keyed by
session id, with the file name in a `batch_file` header (the layout in the generator's header),
so the same feed could be read from the folder and from the topic. The same job was run with
`SOURCE=kafka`. Evidence: `evidence/production/queue_swap.txt`.

## Decision

Keep the folder for now. The swap is small and safe for the job, but it needs the web team to
publish messages instead of files and someone to run a broker, and nothing measured needs it
today. **Recommendation, 22 December 2026:** do not swap now; revisit by **31 March 2027**, or
earlier if any condition under "What would make me revisit this" is met.

## Alternatives considered

### Alternative A: Swap now

- **How it would work:** the storefront publishes to the topic; the job reads the topic.
- **Why it is attractive:** no folder to list, a broker that keeps the order of each
  session, and room for several consumers.
- **Why rejected:** the folder meets the 30-second promise with a large margin at today's
  volume and at tripling (`latency_report.md`) once it is on a Docker volume (ADR-004). The
  swap adds a broker to run and monitor, a change for the web team, and an alert that no
  longer fits (below), to fix a problem we do not have.

### Alternative B: Keep the folder and never plan the swap

- **How it would work:** nothing.
- **Why it is attractive:** zero work.
- **Why rejected:** Nana does not want rework, and the evidence shows she can have the swap
  cheaply, so there is no reason to treat it as a rewrite. This ADR is the plan.

## Consequences

- **What this buys:** a clear, tested answer to "what would the swap really cost?" and a
  plan that is cheap to follow: the job changes in 18 lines and the data does not change at
  all, so Nana does not face a rewrite, and the folder keeps working in the meantime.
- **What changed in the job:** only where the lines come from. One new function,
  `kafka_lines()` (18 lines), three settings (`SOURCE`, `KAFKA_BOOTSTRAP`, `KAFKA_TOPIC`) and
  one branch in `main()`, in a job of 226 lines. It returns the same three columns the folder
  reader does (the line; the file name from the `batch_file` header; the message time as the
  landing time).
- **What did not change:** the parser (`jobs/shopper_parse.py`, 152 lines), the table
  definitions (`sql/001_schema.sql`), the scoreboard refresh (`sql/002_refresh_scoreboard.sql`),
  the keys, the one-transaction write, the ledger and the quarantine. Reading the topic
  produced **identical tables** to reading the folder for the same feed: 4,668 raw events,
  24 quarantined lines, 105 scoreboard rows, and the same content fingerprint for each.
- **Replay onto the topic is duplicate-safe.** `event_generator.py --replay ... --sink kafka`
  re-sent 30 files (2,291 messages). Every row was ignored and the three fingerprints did not
  move (ADR-005 explains why).
- **Where the job's position is recorded:** in **Spark's checkpoint**, not in the broker.
  The checkpoint holds the next offset to read for each partition
  (`{"shopper-events":{"0":1753,"1":1670,"2":1605}}`), and the broker's consumer-group list
  was empty for this job. This matters on a restart and on a loss:
  - restart with the checkpoint: the job carries on from those offsets;
  - **checkpoint lost:** the job has no memory and starts from the earliest message still on
    the topic. In the test it read all 7,009 messages again, ignored every one, and left the
    tables identical. That is harmless only for as long as the messages exist;
  - broker offsets are the opposite arrangement (position kept by the broker per consumer
    group): a lost job state then costs nothing, but the position is outside the job's
    transaction. Here the database write and the position move together or not at all, which
    is the property the drills rely on.
- **Partitions:** the topic has 3. Messages are keyed by session id, so order is guaranteed
  **within a partition, which means within a session**, and not between sessions. This
  pipeline does not depend on order: events are placed by their own time and writes are
  idempotent. For scaling, three partitions allow at most three readers working in
  parallel; more needs more partitions, and changing the partition count changes which
  partition a session key maps to, so a session's order is not preserved across the change.
- **Retention:** the broker keeps messages for **7 days** (`retention.ms` 604,800,000) with no
  size limit, as shipped; I did not change it. Consequences: a lost checkpoint can be
  recovered from the topic only back seven days; a job down for more than seven days would
  find its saved position has been deleted and fail rather than skip silently; and the
  database, not the topic, is the long-term record.
- **What this costs:** a broker container (1 CPU, 1.5 GB, outside Spark's 2 CPUs); producers
  that publish messages; and **parts that did not carry over**:
  - the freshness alert (ADR-002) watches the landing folder for waiting files, which a
    topic does not have. Its in-flight and slow-batch signals still work; the "file waiting"
    signal needs replacing with broker lag;
  - `scripts/status.py` and `scripts/reconcile.py` read the folder; reconciling a topic needs a
    count of messages, which the replay test did by hand;
  - **latency was not measured on the topic.** The first batch of 4,718 rows took 26 s,
    which includes start-up; I did not run a steady-state test, so I cannot say the 30-second
    promise holds on the queue.
- **What it costs the client if I am wrong:** if the web team moves to the queue before the
  alert is adapted, a stuck job would go unannounced. If the retention were lowered, a long
  outage could lose data the database never received.
- **What would make me revisit this:**
  - sustained volume nearing 1,000 events per second (ADR-003) or a second consumer of the
    feed;
  - the web team wanting to stop writing files;
  - the folder (ADR-004) failing in production with a share Kloud Kart does not control;
  - a date: 31 March 2027, to re-check the volume.

## What this survives

- **Tripling:** the swap is not required for it; the folder holds (`latency_report.md`).
- **A swap to a queue:** yes for correctness, shown above. Not shown: latency, a kill drill on
  the topic path, several readers, or a broker restart.
