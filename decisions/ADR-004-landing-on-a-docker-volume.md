# ADR-004: Keep the landing folder and the checkpoint on Docker volumes, not on the Windows shared drive

- **Status:** Accepted
- **Date:** 2026-12-22
- **Decision owner:** michael-boakye

## Context

The compose file warned that Docker Desktop's shared folders are slow on Windows and that
"listing a folder that keeps growing gets slower: measure what that costs your 30 seconds."
I measured it, and it costs the 30 seconds.

Spark's file source lists the whole landing folder on every cycle. On the shared drive each
listing was slow, and slower the more files the folder held, so the delay grew as the day's
files piled up:

- **Listing cost** (`ls -l`, job idle, 5 repeats): 725 files took **1.6 s** and 2,849 files
  took **7.3 s** on the shared drive; 1,500 files took **34 ms** on the container's own
  disk; 3,000 files took **48 ms** on a Docker named volume.
- **In the 20-minute live run** the mean landed-to-queryable delay rose from **6.3 s**
  (first 67 files in the folder) to **13.6 s** (files 301 to 399), worst batch 20.0 s.
- **In the load test** Spark broke the 30-second promise at 640 events/s with 1,431 files
  in the folder (p95 50.3 s); the time from one commit to the next grew from 16.0 s to
  23.9 s over the step. The same step with the folder on the container's disk held at
  p95 8.4 s with the cycle flat at 4.9 s.
- **Extrapolated, not measured:** at the normal feed's one file every three seconds the
  shared drive would lose the promise after roughly 36 to 72 minutes
  (`latency_report.md`).

Nana's first rule is a number she can rely on, and a pipeline that is fresh for the first
hour of the day and stale after it fails that.

## Decision

Set `LANDING_DIR=spark_landing` and `CHECKPOINT_DIR=spark_checkpoints` in `.env`, which the
compose file already declares as Docker named volumes. The landing folder and the
checkpoint live inside Docker, not on the Windows drive. In this lab the generator
therefore runs inside the Spark container, as the compose file describes.

## Alternatives considered

### Alternative A: Keep the shared-drive folder and document the limit

- **How it would work:** nothing changes; the runbook says the promise holds for about an
  hour and then the folder must be emptied.
- **Why it is attractive:** zero change, the feed stays visible in Windows Explorer, the
  generator keeps running on the host with none of its CPU charged to the container.
- **Why rejected:** the failure is silent until the alert fires, it recurs every day, and
  "empty the folder" means moving generator output, which the lab forbids.

### Alternative B: Move processed files out of the folder (archive after commit)

- **How it would work:** after a batch commits, move its files to an archive folder, so
  the landing folder stays small on any mount. Spark's file source has an option for it
  (`cleanSource`).
- **Why it is attractive:** it fixes the cause on any storage, including a real network
  share, and it is what a production feed would normally do.
- **Why rejected here:** it moves the feed files, which in this lab are evidence that must
  not be modified, moved or deleted; and a second writer in the folder adds a new failure
  to rehearse (a file moved before its batch commits would be lost to a re-read). It
  remains the right fix for a real storefront share; see "What would make me revisit this".

### Alternative C: Tune Spark's file listing

- **How it would work:** options such as `maxFileAge` or `latestFirst`.
- **Why it is attractive:** no change to where the files live.
- **Why rejected:** they bound how much file state Spark keeps, not how many files it has to
  list each cycle, so they do not remove the listing cost. I did not test them.

### Alternative D: Stop listing a folder: a queue

- **How it would work:** the feed arrives as messages, not files (the stretch goal).
- **Why it is attractive:** nothing to list; the broker records the position.
- **Why rejected for now:** not built, and not needed to fix this; the files are the
  contract with the web team today.

## Consequences

- **What this buys:** a delay that stays well inside the promise as the folder grows.
  Measured on named volumes, Spark pinned to 2 CPUs and 4 GiB, generator inside the
  container: 20 minutes of normal feed, then 5 minutes at 320 events/s, then 3 minutes at
  640, 3,032 files and 243,012 rows in one folder, one job running throughout:

| Files already in the folder | Batches | Mean delay | p95 | Worst |
|---|---|---|---|---|
| 1 to 100 | 51 | 5.6 s | 6.8 s | 7.0 s |
| 101 to 200 | 60 | 5.1 s | 6.4 s | 6.7 s |
| 201 to 400 | 121 | 5.0 s | 6.3 s | 6.9 s |
| 401 to 800 | 19 | 6.7 s | 7.0 s | 7.1 s |
| 801 to 1,600 | 41 | 6.8 s | 7.4 s | 10.0 s |
| 1,601 to 3,200 | 37 | 7.5 s | 8.1 s | 8.2 s |

  Over all 329 steady batches (after a 45 s warm-up): median 5.8 s, p95 7.6 s, worst 10.0 s,
  **0 over 30 s**. Every row reconciled: all 7 checks pass (`evidence/production/volume_vol1/reconcile.txt`; no generator manifest was kept for this run, so the two manifest checks did not apply).
  The same folder size on the shared drive was past 30 s.
- **What this costs:**
  - **The feed is no longer a folder you can open in Windows.** Reading the log, the
    checkpoint and the feed goes through Docker (`docker compose exec`, `docker compose cp`).
    `scripts/status.py` and `scripts/reconcile.py` were changed to do that, and the runbook's
    commands with them.
  - **In this lab the generator shares the 2 CPUs with Spark**, so the numbers are slightly
    conservative. In real life the storefront writes the files elsewhere.
  - **The volumes live inside Docker's disk**: `docker compose down -v` deletes the feed
    and the checkpoint. Anything that must survive has to be copied out first.
  - **It is not perfectly flat.** The mean rose from about 5 s to about 7.5 s across 3,000
    files. The later bins also coincide with the higher-rate phases, so folder size and
    rate are mixed and I cannot separate them. That is a slope of roughly a millisecond
    per file, against about twenty on the shared drive, but it is not zero.
- **What it costs the client if I am wrong:** if the production feed lands on a network
  share and not a Docker volume, the original slowdown returns; the freshness alert
  (ADR-002) would announce it, and the fix is Alternative B or a queue. If the small
  residual slope turns out to matter at a full day's file count, the same fix applies.
- **What would make me revisit this:**
  - the storefront delivering files to a network share or object storage Kloud Kart does
    not control: archive processed files (Alternative B) or move to a queue;
  - a folder holding more than about 10,000 files, or a mean delay over 15 s in
    `v_batch_latency`;
  - a day-long run showing the slope is steeper than measured here.

## What this survives

- **Tripling and tripling with a flash sale:** yes. On the volume the run covered 320 and
  640 events/s with the folder at 1,000 to 3,000 files, all inside 30 s (worst 10.0 s).
- **A full day of files:** not tested. At one file every three seconds a day is about
  28,800 files; the longest folder I measured on the volume held 3,032.
- **A swap to a queue:** not tested; this decision does not depend on it.
- **Not shown:** Linux or macOS hosts, a restart of the stack with the volume kept, and
  what the generator inside the container costs in CPU at each rate (it was running in
  every measured step).

Evidence: `evidence/production/volume_vol1/` (`result.json`, `reconcile.txt`, logs),
`evidence/production/load_local/` (container-disk load steps), `latency_report.md`.
