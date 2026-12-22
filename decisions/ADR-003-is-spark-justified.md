# ADR-003: Is Spark justified at this volume? No: at today's volume and at three times it, a plain polling program is enough

- **Status:** Accepted
- **Date:** 2026-12-22
- **Decision owner:** michael-boakye

## Context

Nana asked, fairly, whether Kloud Kart has any "big data", and wants a real answer
without paying for what she does not need. A developer favours polling the folder every
minute; Spark is the lab's required engine. The question is whether Spark earns its place
here, answered from measurements on the same 2 CPUs and 4 GiB, not from reputation.

What the feed delivers today, measured: **26.3 events per second** (31,538 rows in a
20-minute run; 26.1 in a 3-minute step), in a file of 40 to 120 rows about every 3 s.
Tripling is about **80** events per second. Tripling with a flash sale on top (traffic
doubles) is about **160**. Spark runs in local mode in a container pinned to 2 CPUs and
4 GiB; PostgreSQL has no limit.

To give the simpler design a fair hearing I built it (`jobs/baseline_poller.py`, 222
lines, plain Python) and ran both through the same load harness
(`scripts/load_test.py`). It applies the same cleaning rules, keys, one-transaction write
and scoreboard SQL as the Spark job, and on the 60-file development feed it produced
identical tables: the same raw rows (4,668), quarantined lines (24), revenue (GHS
291,416.93), and the same content fingerprints for event ids, quarantined lines and the
scoreboard. The two compute their `row_hash` from slightly different text forms of the same
cleaned values, so those hashes differ by design and were not compared. The check was repeated
after both were refactored, and `tests/test_shopper_parse.py` now holds them to the same
decision on 38 cases.

## Decision

Spark is **not justified by volume** at Kloud Kart's current size, nor at three times it,
nor at three times with a flash sale. The simple design, a program that scans the folder
every 5 seconds, meets the 30-second promise at those volumes with several times the
headroom and a small fraction of the CPU. I deliver the Spark pipeline because the lab
requires it, and I recommend Kloud Kart run the simple design unless one of the revisit
conditions below is met. The tables, keys and SQL are the same for both, so the choice
can be reversed without redoing the schema or the scoreboard.

## Alternatives considered

### Alternative A: Spark Structured Streaming (what the lab delivers)

- **How it would work:** the pipeline as built: `jobs/stream_events.py`.
- **Why it is attractive:** it records its own progress in a checkpoint and replays a
  batch that was cut short (rehearsed: `evidence/scratch/rehearsal_drill1.txt`); it has a
  built-in Kafka source, so a swap to a queue should change little (not tested); it can
  scale across machines (not tested).
- **Why rejected as the recommendation:** at this volume none of that is being used, and it
  costs more: see the measured costs below.

### Alternative B: Poll the folder every minute, as the developer suggested

- **How it would work:** a program that wakes once a minute and loads whatever landed.
- **Why it is attractive:** the simplest thing that could work.
- **Why rejected:** it cannot meet the promise whatever the engine. Measured with the
  baseline polling every 60 s at the normal feed: median 58.9 s, p95 59.0 s, all 4 steady
  batches over 30 s. A file landing just after a poll waits almost a minute before work
  begins. The interval must be well under 30 s (I used 5 s).

### Alternative C: The simple poller (the recommendation)

- **How it would work:** one process, every 5 s: list the folder, read files it has not
  seen (remembered in a table, in the same transaction as the rows), clean them, write.
- **What it needs at today's volume and at tripling:** one single-threaded process, a 5 s
  loop, one extra table (`poller_files`), the same cleaning rules ported (230 lines
  against 152 + 226 for the Spark pair), the same alert, and the same runbook steps for
  restart.
- **Why it is attractive:** measured against Spark on the same 2 CPUs, steady p95 delay:

| Events/s | Spark, shared drive | Spark, container disk | Poller, shared drive | Poller, container disk |
|---|---|---|---|---|
| normal (~26) | 7.6 s | not run | 4.2 s | not run |
| 80 (3x) | 8.6 s | not run | 5.2 s | not run |
| 160 (3x + flash) | 11.8 s | 6.9 s | 5.4 s | 5.1 s |
| 320 | 21.4 s | 7.3 s | 5.8 s | 5.2 s |
| 640 | **50.3 s, broke** | 8.4 s | 6.5 s | 5.5 s |
| 1,280 | 139.7 s | 24.0 s | 8.3 s | 5.9 s |
| 2,560 | not run | **77.6 s, broke** | **37.3 s, broke** | 7.5 s |
| 5,120 | not run | 237.0 s | not run | **106.0 s, broke** |

  Every step reconciled for both designs. Mean CPU of the container's 200% at 1,280
  events/s: Spark 83% (shared drive) or 133% (container disk), poller 14% or 18%. Peak
  memory at 2,560 events/s on the container disk: Spark 2.7 GiB, poller 0.5 GiB.
- **Why it is not simply "better":** see the caveats below. It is untested where Spark
  was tested.

### Alternative D: A larger system (a queue plus several consumers, or a cluster)

- **How it would work:** Kafka-style queue, parallel consumers, or Spark across machines.
- **Why it is attractive:** the only way to go beyond what one machine does.
- **Why rejected:** nothing measured needs it. The highest rate either design held on
  2 CPUs was 2,560 events/s, about 100 times today's feed.

## Consequences

- **What this buys:** by not choosing Spark, Kloud Kart avoids what Spark costs here: about
  6 to 25 times the mean CPU (6 times at 1,280 events/s, 25 times at 160, where the poller is
  nearly idle) and 3 to 6 times the peak memory at the same rate; a start-up batch of about
  12 s; a median delay of about 6 to 7 s at normal volume against 3 to 5 s (about 3.3 s of each
  cycle goes on planning and listing outside the write); a Java runtime and a pinned set of
  jars in the image; and sensitivity to the folder: on the Windows shared drive Spark broke at
  640 events/s, against the poller's 2,560, and its delay grew with every file added
  (`latency_report.md`). At this volume Spark bought no speed: the poller was faster at every
  rate both held.
- **What this costs:** what Spark would have bought. It records its own progress and replays a
  cut-short batch (rehearsed on this pipeline, `evidence/scratch/rehearsal_drill1.txt`), and it
  has a ready path to a queue (ADR-007) and to more machines (not tested). The simple design
  has to do its own recovery: its progress is a table written in the same transaction as the
  rows, which should be as safe, but I did not kill it mid-batch.
- **What it costs the client if I am wrong:** if volume grows faster than expected and
  the poller is in place, one process saturates and the 30-second promise is lost until
  the work is split or moved to Spark. The cost is bounded because the tables, keys and
  SQL are shared: swapping the reader does not touch the schema or the scoreboard.
- **What would make me revisit this:**
  - sustained volume approaching **1,000 to 2,500 events per second** (roughly 40 to
    100 times today) on one 2-CPU machine: Spark started to fail between 1,280 and 2,560,
    and the poller held to 2,560 but is untested above it with its cap lifted;
  - a need to read from a queue with several consumers, or to join the feed to other
    large data;
  - a team that already runs Spark and would rather maintain one engine;
  - the poller's recovery proving weaker than Spark's in a drill (see below).

## What this survives

- **Tripling:** yes. At 80 events per second the poller's p95 was 5.2 s and Spark's 8.6 s;
  both far inside 30 s.
- **Tripling with a flash sale (160/s):** yes, p95 5.4 s and 11.8 s (6.9 s on the container
  disk).
- **Where the answer flips:** I did not measure a flip. On one 2-CPU machine the simple
  design was ahead of Spark at every rate both held, so there is no volume within one
  machine at which Spark was faster. The answer should flip when one machine stops being
  enough, which on these numbers is somewhere above about 2,500 events/s (the highest rate
  the poller held), about 100 times today. That is an inference: I did not test a second
  process or a cluster, so I cannot show that Spark scales past it.
- **A swap to a queue:** tested for the Spark job only (ADR-007): the source changes in 18 lines
  and the checkpoint keeps the position. The poller was not run against a queue; its reader
  would be rewritten and the position moved to the queue's consumer-group offsets.

## Caveats on the comparison

- **The poller's advantage is partly how I wrote it.** It remembers file names and only
  inspects files it has not seen, so the slow folder listing that hurt Spark on the
  shared drive barely touches it. Spark's file source checks every listed file. A tuned
  Spark job might narrow the gap; I did not tune it, and I did not try a higher
  `MAX_FILES_PER_TRIGGER`.
- **Both caps are mine.** Each design handles at most 200 files per batch. The poller's
  break at 5,120 events/s lands exactly on that cap: its batches were 200 files each but
  the write took only 2.5 s for about 16,000 rows (about 6,300 rows/s of write time), so
  its real limit may be higher. Spark's break at 2,560 also has the cap in play but its
  write time was longer (4.4 s median).
- **Recovery was tested on Spark only.** I rehearsed a kill before and after the commit,
  a scoreboard rebuild and a checkpoint reset on the Spark job. For the poller I proved
  identical tables and a clean load; I did not kill it mid-batch, and its
  re-upload safety rests on the same keys but was not run.
- **Storage.** The shared-drive columns reflect a slow mount that grows slower as files
  accumulate; the pipeline now uses Docker volumes (`ADR-004`), which are the container-disk
  columns' conditions.
- **Single runs.** One 3-minute run per cell, no repeats. The generator ran inside the
  container for the container-disk columns and on the host for the shared-drive columns.
- **No real flash sale and no cluster.** Rates simulate the flash sale; nothing larger
  than one 2-CPU container was tried.

Evidence: `evidence/production/load/`, `load_local/`, `load_poller/`,
`load_poller_local/`, `load_poller_60s/`, `load_matrix.log`; figures and method in
`latency_report.md`.
