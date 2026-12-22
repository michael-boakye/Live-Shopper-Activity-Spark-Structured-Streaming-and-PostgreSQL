# Kloud Kart live shopper activity (Module 5B)

A streaming job that watches shopper events (views, cart adds, purchases) arrive as CSV
files and keeps a live, per-category scoreboard in PostgreSQL, so Nana Adjei can see a
promotion as it happens. It must be fresh within 30 seconds, count nothing twice, survive a
messy feed, and say so when it stops being fresh. Everything runs in Docker on one machine:
the Spark container is pinned to **2 CPUs and 4 GB**, and any number in this project that
does not state a machine was measured on that.

Written for someone who has never seen the code. For running it day to day, use
[runbook.md](runbook.md).

## Prerequisites

| Needed | Version used | For |
|---|---|---|
| Docker Desktop (Docker Engine, Compose) | Engine 29.9.3, Compose v5.7.1 | everything |
| Python | 3.15.2 (3.10 or later needed: the tests use `X | None`) | the scripts and host tests |
| `kafka-python` | 3.0.11 (`pip install -r requirements.txt`) | only the queue stretch (`scripts/publish_folder_to_topic.py`) |
| Images (pinned in `docker-compose.yml` and `spark/Dockerfile`) | `postgres:16`, `apache/spark:4.1.3-scala2.13-java17-python3-ubuntu`, `redpandadata/redpanda:v26.2.3`, `axllent/mailpit:v1.31.3` | the stack |

Developed on Windows 11 with Git Bash and PowerShell 5.1. In Git Bash prefix any command
containing a `/opt/...` path with `MSYS_NO_PATHCONV=1`; PowerShell needs nothing. Run the
scripts as `python scripts/<name>.py` from the project folder (not `python -I`, which hides the
shared helper `scripts/kloudkart.py`).

## Run it from nothing

```
cp .env.example .env              # then put a password in POSTGRES_PASSWORD and the same one in PGPASSWORD
docker compose --profile alerts up -d --build
docker compose exec -d spark sh -c 'spark-submit /opt/kloudkart/jobs/stream_events.py >> /opt/kloudkart/checkpoints/job.log 2>&1'
docker compose exec -d spark python3 /opt/kloudkart/event_generator.py --cohort cohort_1 --out /opt/kloudkart/landing --minutes 20 --emit-truth /opt/kloudkart/checkpoints/truth.json
```

Passwords live in `.env` only, which is ignored by git; `.env.example` has no secret in it. The
first command starts the database, the Spark container, the alert and a mail catcher. The job
creates its own tables (`sql/`) on start. The generator runs inside the Spark container, so its CPU
counts against the same 2 CPUs (ADR-004). `python scripts/clean_run.py --yes` does all of this, and more,
in one command, and records it (see "Results"); `--yes` is required because it first deletes the
database and both volumes.

While it runs:

```
python scripts/status.py                 # one screen: running? stuck? fresh? exit 0 = healthy
python scripts/watch_scoreboard.py       # the live scoreboard and the cart-to-purchase watch
python scripts/reconcile.py              # proves every row is accounted for (copies the feed out of Docker)
```

The mail catcher's inbox (where the freshness alert arrives) is http://localhost:8025 and the Spark
UI is http://localhost:4040, or the port in `SPARK_UI_PORT` if another project holds 4040.

To prove a re-upload is safe, send an afternoon again and compare the tables before and after:

```
docker compose exec spark python3 /opt/kloudkart/event_generator.py --replay /opt/kloudkart/landing --out /opt/kloudkart/landing
sh scripts/snapshot_tables.sh            # row counts and content fingerprints: run before and after, they must match
```

Stop the job with `docker compose exec spark pkill -f stream_events.py`. **Do not** run
`docker compose down -v` unless you mean to delete the feed, the checkpoint and the database.

## Tests

```
python -m unittest discover -s tests -v                                              # 45 pass here (poller rules 20, alert 20, view 5); the two Spark modules are skipped; the 5 view tests need the database container
docker compose exec spark spark-submit /opt/kloudkart/tests/test_shopper_parse.py   # 11 parser tests, inside the container
docker compose exec spark spark-submit /opt/kloudkart/tests/test_stream_events.py   # 9 write-path tests, inside the container
python scripts/check_deliverables.py                                                 # every deliverable exists, is complete and clean
```

## Results

The from-scratch run (`python scripts/clean_run.py`, 2026-12-22 03:02 UTC, before the `--yes` safety flag was added, 2 CPUs and 4 GiB,
cohort `cohort_1`, 20-minute feed) in `evidence/production/clean_run/`:

| What | Result |
|---|---|
| Feed | 400 files, 31,657 rows; 31,247 stored, 180 set aside, 230 exact repeats ignored |
| Landed to queryable, after a 45 s warm-up (232 batches) | median 4.9 s, p95 6.3 s, worst 6.9 s, none over 30 s |
| The same including Spark's cold start (239 batches) | worst 18.0 s, none over 30 s |
| Reconciliation, before and after replaying 200 files | all checks pass both times; raw, quarantine and scoreboard fingerprints identical |
| Late events | 128 rows kept in their own minute (worst about 30 hours); none set aside as `too_late` |
| Freshness alert on a brand-new stack | no email |
| Tests | 45 host tests pass (the two Spark modules are skipped there); 11 Spark parser tests and 9 write-path tests pass |

**Which run each number comes from.** `data_findings.md` and `client_memo.md` use the first
production run (399 files, 31,538 rows, run `a8e83bccdc38`, 2026-12-21; records in
`evidence/production/`), and each figure there cites its record. The from-scratch run above has the
same faults in the same counts (`data_findings.md`, "Could not verify") and a longer feed, so its
totals differ slightly. `latency_report.md` reports both.

## Decisions at a glance

| ADR | Decision | The number or evidence behind it |
|---|---|---|
| [001](decisions/ADR-001-postgres-write-path.md) | Write each batch from the job in one transaction with upserts, not Spark's append writer | a batch killed before or after its commit is stored exactly once |
| [002](decisions/ADR-002-freshness-alert.md) | The alert is a separate container, one email per incident, cleared after 30 clean seconds | fired at 39 s behind, stayed at one email through 110 s of breach, cleared after the fix |
| [003](decisions/ADR-003-is-spark-justified.md) | Spark is not justified by volume today or at three times it; a plain poller does the job | both hold the 30 s promise at 26, 80 and 160 events/s; the poller at about a tenth of the CPU |
| [004](decisions/ADR-004-landing-on-a-docker-volume.md) | Keep the landing folder and checkpoint on Docker volumes, not the Windows drive | 3,032 files, worst batch 10.0 s; the shared drive passed 30 s by about 1,400 files |
| [005](decisions/ADR-005-duplicate-safety.md) | Key raw events on `(event_id, row_hash)`; rebuild the scoreboard from them, never add to it | 199 re-sent files changed no table |
| [006](decisions/ADR-006-late-data.md) | Place a late event in its own minute up to 48 hours late; set older ones aside | the feed's worst case is about 30 hours; all 128 late rows kept |
| [007](decisions/ADR-007-swapping-the-folder-for-a-queue.md) | The folder can be swapped for a queue in 18 lines; do not swap yet; revisit by 31 March 2027 | the job on a topic produced identical tables; replay and a lost checkpoint changed nothing |

## Deliverables

| Deliverable (from the brief) | Where |
|---|---|
| Written diagnosis | [data_findings.md](data_findings.md) (numbers from `scripts/findings_numbers.py`) |
| Working pipeline and the SQL for every table | `jobs/stream_events.py`, `jobs/shopper_parse.py`, `sql/001_schema.sql`, `sql/002_refresh_scoreboard.sql` |
| ADRs on writing to PostgreSQL, duplicate safety, late data | [ADR-001](decisions/ADR-001-postgres-write-path.md), [ADR-005](decisions/ADR-005-duplicate-safety.md), [ADR-006](decisions/ADR-006-late-data.md) |
| Latency report | [latency_report.md](latency_report.md) |
| Load test and "Is Spark justified at this volume?" | `scripts/load_test.py`, `evidence/production/load*/`, [ADR-003](decisions/ADR-003-is-spark-justified.md) |
| Freshness alert, shown firing and clearing | `jobs/freshness_alert.py`, [ADR-002](decisions/ADR-002-freshness-alert.md), `evidence/production/alert_demo.txt`, `evidence/production/job_down_alert_demo.txt` (job killed, no feed) |
| Runbook and post-mortem | [runbook.md](runbook.md); [postmortem.md](postmortem.md) covers a **self-run rehearsal** of drill 1 (real kill, live feed) and is to be replaced after the instructor's drill (below) |
| One-page memo to Nana | [client_memo.md](client_memo.md) |
| One improvement beyond the brief | [improvement.md](improvement.md) (summary below) |
| Stretch: swap the folder for a queue | [ADR-007](decisions/ADR-007-swapping-the-folder-for-a-queue.md), `evidence/production/queue_swap.txt` |
| Where the landing folder lives | [ADR-004](decisions/ADR-004-landing-on-a-docker-volume.md) |

## Improvement beyond the brief

**A live cart-to-purchase watch** (`sql/003_live_conversion.sql`, `scripts/watch_scoreboard.py`,
[improvement.md](improvement.md)). The scoreboard shows views, cart adds and purchases; it does not
tell the person watching that carts are filling and purchases are not, which is what went unseen in
last month's flash sale on phone accessories. The view `v_conversion_live` compares the latest 15
minutes with the 15 before, per category, and marks a category `FALLING` when it had at least 30 cart
adds in both windows and purchases per 100 carts dropped by 30% or more. It is shown on the real feed
(all quiet, as expected) and on synthetic data with a known surge (5 tests,
`evidence/production/improvement_demo.txt`). The two thresholds are starting points, not tuned values.

## Ports the stack exposes

Meant for a single trusted development machine. Docker publishes these on every interface of the
host unless you change the mapping in `docker-compose.yml`; none of them should be reachable from a
network you do not control.

| Service | Host port (setting) | Authentication | What it is |
|---|---|---|---|
| PostgreSQL | 5432 (`POSTGRES_PORT`) | the password from `.env` | the analytics database |
| Spark UI | 4040 (`SPARK_UI_PORT`) | none | read-only job monitoring, while a job runs |
| Mail catcher | 8025 web, 1025 SMTP (`MAILPIT_UI_PORT`, `MAILPIT_SMTP_PORT`) | none | where the freshness alert arrives; local only, nothing is sent out |
| Redpanda | 19092 (`REDPANDA_KAFKA_PORT`), only with `--profile kafka` | none | the queue stretch |

The scripts call the mail catcher over plain HTTP on `localhost` (`http://localhost:8025`), which stays on
the machine; they use no other network address.

## Design notes: validation, errors and logging

- **Input is validated in one place per implementation.** Every feed line is checked by
  `jobs/shopper_parse.py` (the pipeline) before anything is stored: field count first, then the event
  time, event type, category, and for purchases quantity, price and currency. A line that fails is
  never dropped and never crashes the job: it is stored whole, with its reason, in `quarantine_events`.
  The same rules are in `jobs/baseline_poller.py` for the benchmark, and `tests/test_shopper_parse.py`
  holds the two to identical decisions.
- **Errors in the job** are not caught around the write: a failed batch is rolled back whole and
  Spark's checkpoint replays it, which is safe because writes ignore anything already stored (ADR-005).
  The job logs one UTC-timestamped line per committed batch to stdout (the job log).
- **Errors in the alert** are caught only where they mean "freshness cannot be checked" (database
  unreachable, landing folder unreadable); each is logged in full to stderr and turned into an alert.
  Anything else stops the process with its traceback and the container restarts it.
- **Errors in the scripts** (Docker down, a container missing, a command failed) are one
  `ProjectError` reported as a single line with exit code 2 (`scripts/kloudkart.py`); bad arguments are
  usage errors from `argparse`.

## Changes to the starter bundle

`event_generator.py` and `spark/Dockerfile` are byte-identical to the bundle in
`resources Module 05.zip`. Two files differ, deliberately:

- `docker-compose.yml`: a read-only `./sql` mount and a read-only `./tests` mount on the Spark service;
  the `freshness_alert` service (profile `alerts`, 0.25 CPU and 128 MB, outside the Spark container's
  pinned 2 CPUs and 4 GB); and a comment pointing at ADR-004. The Spark limits are untouched.
- `.env.example`: `LANDING_DIR` and `CHECKPOINT_DIR` point at the Docker volumes, with a comment, instead
  of host folders (ADR-004). The password lines are still empty.

## Layout

```
.
├── decisions/
│   ├── ADR-001-postgres-write-path.md
│   ├── ADR-002-freshness-alert.md
│   ├── ADR-003-is-spark-justified.md
│   ├── ADR-004-landing-on-a-docker-volume.md
│   ├── ADR-005-duplicate-safety.md
│   ├── ADR-006-late-data.md
│   └── ADR-007-swapping-the-folder-for-a-queue.md
├── evidence/
│   ├── production/   (124 files)
│   └── scratch/   (31 files)
├── jobs/
│   ├── baseline_poller.py
│   ├── freshness_alert.py
│   ├── rebuild_scoreboard.py
│   ├── shopper_parse.py
│   └── stream_events.py
├── scripts/
│   ├── check_deliverables.py
│   ├── clean_run.py
│   ├── findings_numbers.py
│   ├── growth_check.py
│   ├── kloudkart.py
│   ├── load_test.py
│   ├── profile_landing.py
│   ├── publish_folder_to_topic.py
│   ├── reconcile.py
│   ├── snapshot_tables.sh
│   ├── status.py
│   └── watch_scoreboard.py
├── spark/
│   └── Dockerfile
├── sql/
│   ├── 001_schema.sql
│   ├── 002_refresh_scoreboard.sql
│   └── 003_live_conversion.sql
├── tests/
│   ├── test_baseline_poller.py
│   ├── test_conversion_view.py
│   ├── test_freshness_alert.py
│   ├── test_shopper_parse.py
│   └── test_stream_events.py
├── .env.example
├── .gitignore
├── README.md
├── client_memo.md
├── data_findings.md
├── docker-compose.yml
├── event_generator.py
├── improvement.md
├── latency_report.md
└── runbook.md
```

`evidence/` holds records of real runs. `evidence/production/` is what the documents cite;
`evidence/scratch/` is rehearsals, development runs and smoke tests, kept apart on purpose.

## Evidence index

All times are UTC. A folder's `step_N.json`/`result.json` files are the machine-readable record; the
console log beside it shows the command's output.

| Path | What it shows | Command (date) |
|---|---|---|
| `evidence/production/clean_run/` and `clean_run_final.log` | the from-scratch run: result, steps, reconciliation before and after a replay, fingerprints, tests, status, job log, findings numbers | `python scripts/clean_run.py --minutes 20` (2026-12-22 03:02; the `--yes` flag was added afterwards and changes nothing else) |
| `evidence/production/volume_vol1/` and `growth_check.log` | 3,032 files on Docker volumes: delay against folder size, reconciliation | `python scripts/growth_check.py --tag vol1 --phases 0:20,320:5,640:3` (2026-12-22 01:07) |
| `evidence/production/load/`, `load_local/`, `load_poller/`, `load_poller_local/`, `load_poller_60s/`, `load_matrix.log` | every load-test step (asked and achieved rate, delay, CPU and memory, reconciliation) for Spark and the simpler design | `python scripts/load_test.py ...` (2026-12-21 22:48 to 2026-12-22 00:37) |
| `evidence/rehearsal/drill1/` | a self-run rehearsal of drill 1: real `kill -9` mid-batch on a live feed, recovery by the runbook, reconciliation 9 of 9 PASS; the source of `postmortem.md` | commands in `README.txt` inside (2026-12-22 08:28 to 08:38) |
| `evidence/production/job_down_alert_demo.txt` | a self-run rehearsal: the job killed with `kill -9` while no files landed; the alert fired 34 s later and resolved after the restart | commands inside the file (2026-12-22 08:19 to 08:22) |
| `evidence/production/alert_demo.txt`, `alert_demo_replay.log` | the alert firing at 22:30:34 and clearing at 22:34:39 | commands inside the file (2026-12-21 22:29 to 22:34) |
| `evidence/production/replay_proof.txt` | tables identical before and after a replay of 199 files | commands inside the file (2026-12-21 21:59 to 22:02) |
| `evidence/production/reconcile_run1.txt`, `reconcile_after_alert_demo.txt`, `generator_run1.log`, `truth_run1.json`, `findings_numbers.json` | the first production run the findings and memo use | `python event_generator.py --cohort cohort_1 ... --minutes 20` (2026-12-21 21:36) |
| `evidence/production/queue_swap.txt` | the same job reading a topic: identical tables, replay safe, checkpoint lost | commands inside the file (2026-12-22 02:09) |
| `evidence/production/improvement_demo.txt` | the cart-to-purchase watch on real and synthetic data | commands inside the file (2026-12-22 02:04) |
| `evidence/scratch/rehearsal_drill1.txt`, `rehearsal_drill2.txt` | my own rehearsals of the two drills, labelled as such (not instructor drills) | commands inside the files (2026-12-21 22:07 to 22:16) |
| `evidence/scratch/profile_dev_*.json`, `truth_dev_*.json`, `load_smoke*/`, `volume_*smoke/`, `load_test_as_run_spark.py` | development profiles, smoke tests, and the as-run copy of the load script | various (2026-12-21 to 22) |

## Order of work

Commits, oldest first (`git log --reverse --oneline`). The pipeline code and its tests come before the
documents that describe them, and the evidence comes last.

1. `42797ca` build: add compose stack, Spark image, env template and gitignore
2. `066f7c0` chore: add the web team's event generator unchanged
3. `a904fc4` feat: add tables, scoreboard refresh and the cleaning rules
4. `3b12e0c` feat: add streaming job that writes each batch in one transaction
5. `6bb6a03` feat: add freshness alert with one email per incident and heartbeat
6. `1bb99e6` feat: add plain-python poller used as the load-test baseline
7. `394d3d4` test: add Spark parser parity tests and job write-path tests
8. `1e15193` feat: add status and reconcile scripts, scoreboard rebuild
9. `928dfd5` feat: add live conversion watch (improvement beyond the brief)
10. `0b2f8ae` feat: add load-test, from-scratch, profiling and check scripts
11. `fbaf3c7` docs: add data findings ranked by danger to revenue
12. `c6223dd` docs: add ADRs on the write path, duplicate safety and late data
13. `8686977` docs: add latency report and ADRs on alert, Spark and storage
14. `d03574a` docs: add ADR-007 on swapping the folder for a queue
15. `7fd65e0` docs: add runbook, drill rehearsal post-mortem and client memo
16. `28972e8` docs: add README with results, decisions and evidence index
17. `c592182` docs: add evidence from the production runs
18. `20483f3` docs: add drill rehearsal and scratch-run evidence

## What is not done, and what is not proven

- **The two instructor drills have not happened.** Drill 1 was rehearsed by the author on the real
  stack with a live feed and a real `kill -9`: [postmortem.md](postmortem.md) describes it, and says it is a rehearsal;
  the logs are in `evidence/rehearsal/drill1/`. It passed all 9 reconciliation checks and found one runbook gap
  (fixed). Drill 2 was rehearsed on a scratch database only. Both are labelled as rehearsals, never as drills,
  and the post-mortem is to be replaced by one from the instructor's drill. After ADR-004 the runbook's commands for
  reading the checkpoint and log changed; each new form was tried once.
- **Nothing has been checked against Finance.** No Finance figure was supplied (`data_findings.md`,
  "Could not verify"), and nobody but the author has followed the runbook.
- **A full day of files was not tested** (the longest run held about 3,000; a day is about 29,000), and
  each load figure is one run, not a repeat.
- **The queue stretch has no latency measurement** and no kill drill (ADR-007).
