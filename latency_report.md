# Landed-to-queryable latency report

## Target

A file that lands in the feed folder has its rows queryable in PostgreSQL within
**30 seconds**, demonstrated on a real run.

**Answer: it held for the 20-minute live run (worst batch 20.0 s), and it held up to 320
events per second with the folder on the Windows shared drive. On that shared drive it
would stop holding after roughly 35 to 70 minutes of normal feed (an inference, see below),
because the delay grows with the number of files in the folder (section "The delay grows
with the folder"). So the pipeline now keeps its folder and checkpoint on Docker volumes
(ADR-004). On a volume a 3,032-file run stayed inside the promise throughout (worst batch
10.0 s, 0 of 329 steady batches over 30 s; section "After the fix"), and on the container's
own disk the load steps held to 1,280 events per second.**

## Method

- **Hardware.** Spark container pinned to **2 CPUs and 4 GiB**
  (`SPARK_CPUS=2`, `SPARK_MEM_LIMIT=4g`, `SPARK_DRIVER_MEMORY=2g`; confirmed with
  `docker inspect`: 2,000,000,000 NanoCpus, 4,294,967,296 bytes). PostgreSQL 16 runs in its
  own container with **no CPU or memory limit**. Host: Intel Core i7-6820HQ 2.70 GHz,
  4 cores / 8 threads, 31.9 GB RAM, Windows 11, Docker Desktop (VM with 8 CPUs and 15.6 GiB).
  The generator ran on the host unless a table says it ran inside the container.
- **What was timed.** From the file's modification time on landing (`landed_at`,
  set when the generator renames the finished file into the folder) to
  `ingest_batches.committed_at`, which the job writes inside the same transaction that
  stores the rows, a few milliseconds before the commit. It is measured per batch, using
  the **oldest** file in the batch, so it is the worst case for that batch. It is not
  measured per file or per row.
- **Runs, warm or cold, figure reported.** One run per scenario (Runs = 1). Each load
  step is 3 minutes. The first 45 seconds of each load step are excluded as warm-up (the
  first batch of a cold start takes about 12 s); "median", "p95" and "worst" are the
  steady-state figures after that. The live run (399 files, 20 minutes) is reported
  with all batches included, which is the harder figure, and with the first 45 s
  excluded.
- **Reproduce.** Production job stopped, then from the project folder:
  `python scripts/load_test.py --landing-mode local --rates 160,320,640,1280,2560,5120 --minutes 3`
  (folder and checkpoint on the container disk, generator inside the container: the shipped
  setup and the script's default) and
  `python scripts/load_test.py --landing-mode bind --rates 0,80,160,320,640,1280 --minutes 3`
  (folder on the Windows shared drive; this only works with the old `.env` setting
  `LANDING_DIR=./landing` and `CHECKPOINT_DIR=./checkpoints`, which the host needs to see the
  folders). Each step writes `step_N.json` and runs `scripts/reconcile.py`. The first live run:
  the job from `runbook.md` section 2 plus
  `python event_generator.py --cohort cohort_1 --out ./landing_prod --minutes 20` on the old
  setting; its figures come from `ingest_batches` (run `a8e83bccdc38`, batches 0 to 195). The
  from-scratch run: `python scripts/clean_run.py`.
  Note: the shared-drive Spark steps were run with the version of `load_test.py` saved as
  `evidence/scratch/load_test_as_run_spark.py`, before the script was refactored and gained
  `--engine` and `--landing-mode`; its measurements and output files are unchanged, and the
  refactored script was re-run once (a 1-minute step, `evidence/scratch/load_smoke2/`) to check it.

## Results

The normal feed delivers **26.3 events per second** (31,538 rows in 20 minutes; the
3-minute step measured 26.1). Tripling is about 80 per second; tripling with a flash sale
(doubled again) is about 160.

### Live run, normal feed, folder on the shared drive

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| 20 min, 399 files, 31,538 rows, 196 batches, all batches | 1 | 7.4 s | 15.0 s | 20.0 s | Yes, 0 batches over 30 s |
| Same, first 45 s excluded (185 batches) | 1 | 7.4 s | 14.9 s | 20.0 s | Yes |

Every row reconciled: `evidence/production/reconcile_run1.txt`.

### From scratch, on the shipped setup (the final run)

`python scripts/clean_run.py` deletes everything, rebuilds the stack and runs a 20-minute feed with
the folder and checkpoint on Docker volumes and the generator inside the container; 2 CPUs and
4 GiB; one run. 400 files, 31,657 rows, started 2026-12-22 03:02 UTC.

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| All 239 batches, including Spark's cold start | 1 | 4.9 s | 6.3 s | 18.0 s | Yes, 0 batches over 30 s |
| First 45 s excluded (232 batches) | 1 | 4.9 s | 6.3 s | 6.9 s | Yes |

The 18.0 s is the cold start: the first files wait for Spark to warm up. Every row reconciled,
before and after a replay of 200 files, and the alert sent no email (`evidence/production/clean_run/`:
`result.json`, `reconcile.txt`, `steps.txt`).

### Load steps, Spark, folder on the shared drive

| Asked (events/s) | Achieved | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|---|
| normal (~26) | 26.1 | 1 | 6.0 s | 7.6 s | 7.8 s | Yes |
| 80 (about 3x) | 80.0 | 1 | 8.0 s | 8.6 s | 8.9 s | Yes |
| 160 (3x with a flash sale) | 160.0 | 1 | 10.2 s | 11.8 s | 12.0 s | Yes |
| 320 | 320.0 | 1 | 15.2 s | 21.4 s | 23.1 s | Yes |
| 640 | 640.0 | 1 | 35.7 s | 50.3 s | 51.0 s | **No**, all 10 steady batches over 30 s |
| 1,280 | 1,280.0 | 1 | 98.2 s | 139.7 s | 155.2 s | No |

### Load steps, Spark, folder and checkpoint on the container's own disk

The generator ran inside the container here, so its CPU is charged to the same 2 CPUs.

| Asked (events/s) | Achieved | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|---|
| 160 | 160.0 | 1 | 6.5 s | 6.9 s | 7.2 s | Yes |
| 320 | 320.0 | 1 | 6.8 s | 7.3 s | 7.3 s | Yes |
| 640 | 640.0 | 1 | 7.6 s | 8.4 s | 8.8 s | Yes |
| 1,280 | 1,280.0 | 1 | 8.7 s | 24.0 s | 28.6 s | Yes, with 1.4 s to spare |
| 2,560 | 2,560.0 | 1 | 66.6 s | 77.6 s | 77.9 s | **No**, all 28 steady batches over 30 s |
| 5,120 | 5,120.0 | 1 | 157.4 s | 237.0 s | 244.6 s | No |

The generator reached every asked rate, so it was never the limit. Every step
reconciled (no row lost or counted twice). Spark container CPU averaged 79 to 91% of a
possible 200% on the shared drive and 76 to 160% on the container disk (peaks near 200%
from the start-up burst); peak memory was 1.1 to 1.5 GiB and 1.4 to 2.9 GiB of 4 GiB.
Full per-step figures: `evidence/production/load/`, `load_local/`.

## The delay grows with the folder

The latency on the shared drive is not constant: it rises as files accumulate in the
folder, because Spark lists the whole folder every cycle and each listing is slow on the
shared drive.

| Files already landed (live run) | 1 to 67 | 69 to 132 | 134 to 203 | 206 to 298 | 301 to 399 |
|---|---|---|---|---|---|
| Mean delay | 6.3 s | 6.3 s | 7.7 s | 12.9 s | 13.6 s |
| Worst batch | 17.1 s (start-up) | 7.5 s | 14.8 s | 15.9 s | 20.0 s |

Measured separately inside the container (`ls -l`, 5 repeats, job idle): listing
725 files on the shared drive took **1.6 s**; 2,849 files took **7.3 s**; 1,500 files on
the container's own disk took **34 ms**. (Different file counts, so this shows the order
of magnitude, not an exact ratio.) In the 640 events/s step the time from one commit to
the next grew from 16.0 s (first third) to 23.9 s (last third) on the shared drive and
stayed at 4.9 s on the container disk.

**Inference, not measured:** the delay passed 21 s at about 725 files and passed 30 s by
about 1,431 files (the 640 events/s step). At the normal feed's one file every three
seconds, 725 to 1,431 files is about 36 to 72 minutes before the promise is lost on
the shared drive, unless landed files are moved out of the folder or the folder moves to
the container's disk. A 20-minute run could not show this and I did not run an hour.

## After the fix: folder and checkpoint on Docker named volumes (ADR-004)

One continuous run in its own container with the same limits (2 CPUs, 4 GiB), the generator
inside the container: 20 minutes of normal feed, 5 minutes at 320 events/s, 3 minutes at 640;
3,032 files and 243,012 rows landing in one folder, one job running throughout, first 45 s
excluded. One run (Runs = 1). Reproduce:
`python scripts/growth_check.py --tag vol1 --phases 0:20,320:5,640:3`.

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| All 329 steady batches, 3,032 files | 1 | 5.8 s | 7.6 s | 10.0 s | Yes, 0 batches over 30 s |

| Files already in the folder | 1 to 100 | 101 to 200 | 201 to 400 | 401 to 800 | 801 to 1,600 | 1,601 to 3,200 |
|---|---|---|---|---|---|---|
| Mean delay | 5.6 s | 5.1 s | 5.0 s | 6.7 s | 6.8 s | 7.5 s |
| Worst batch | 7.0 s | 6.7 s | 6.9 s | 7.1 s | 10.0 s | 8.2 s |

The delay is not perfectly flat: the mean rose from about 5 s to about 7.5 s across 3,000
files (roughly a millisecond per file, against roughly twenty on the shared drive). The later
columns also coincide with the 320 and 640 events/s phases, so folder size and rate are
mixed together. Every row reconciled (7 checks pass: `evidence/production/volume_vol1/reconcile.txt`).
Listing 3,000 files on a named volume took 48 ms (`ls -l`), against 7.3 s for 2,849 on the
shared drive. Not run: a full day of files (about 28,800 at the normal cadence).

## Before / after: folder on the shared drive vs the container's own disk

| Events per second | Shared drive p95 | Container disk p95 | Change |
|---|---|---|---|
| 160 | 11.8 s | 6.9 s | 4.9 s faster |
| 320 | 21.4 s | 7.3 s | 14.1 s faster |
| 640 | 50.3 s (broke) | 8.4 s | 41.9 s faster |
| 1,280 | 139.7 s (broke) | 24.0 s | 115.7 s faster |

## Caveats

- **One run per scenario.** No repeats, so no spread. A different run could move a
  figure by a second or two; the 1,280 events/s container-disk step passed by 1.4 s and
  could fail on another run.
- **The "flash sale" is simulated by rate.** I used `--rate` at 160 events per second
  and above; I did not use the generator's `--flash-sale` mode, which also makes files
  about twice as large.
- **Not tested at all:** the load steps on a named volume (they used the container's own
  disk; the volume was tested separately, above, over 3,032 files); a run longer than about
  half an hour; a folder holding a full day of files; other hardware.
- **Both designs cap a batch at 200 files** (`MAX_FILES_PER_TRIGGER`). At the highest
  rates this cap is part of what limits throughput. I did not try a higher cap.
- **PostgreSQL has no CPU limit** and shared the host with the containers and the
  generator, so host contention is not controlled.
- **Landing time is the file's modification time on the shared drive**, which may differ
  slightly from when the generator finished writing it.
- **Per batch, not per row.** Rows in the same batch become queryable together at the
  commit; the report uses the oldest file in each batch.
- **A freshness alert watches this number.** It fired at 39 s behind and cleared on a real
  run: `evidence/production/alert_demo.txt`.
