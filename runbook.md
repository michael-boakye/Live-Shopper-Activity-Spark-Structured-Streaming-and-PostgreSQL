# Runbook: live shopper activity pipeline

For whoever is on call and has never seen this code. Every command is run from the
project folder. In Git Bash, put `MSYS_NO_PATHCONV=1` in front of any command that
contains a `/opt/...` path, or Git Bash rewrites the path. PowerShell needs nothing.

## 1. What it is, in five lines

- The web team's feed drops a CSV file into the landing folder every few seconds. The folder is
  a Docker volume (`spark_landing`), not a folder on the Windows drive: see `decisions/ADR-004-landing-on-a-docker-volume.md`.
- One streaming job (`jobs/stream_events.py`) reads each new file and, in one
  database transaction, writes the clean rows to `raw_events`, the unusable lines to
  `quarantine_events`, a per-category per-minute count to `scoreboard`, and a line to
  `ingest_batches`.
- The promise: a landed file is queryable within **30 seconds**. On the volume, a run of
  3,032 files missed it in 0 of 329 steady batches (worst 10.0 s); see `latency_report.md`
  and `evidence/production/volume_vol1/result.json`.
- The job can be repeated safely. Re-reading a file changes nothing, because rows
  are keyed on their content. This is what makes every recovery below safe.
- Everything runs in two containers pinned to **2 CPUs and 4 GB**. Do not raise
  the limits to fix a problem: numbers taken with raised limits do not count.

| Thing | Where |
|---|---|
| Spark container | `liveshopperactivitysparkstructuredstreamingandpostgresql-spark-1` (service `spark`) |
| Database container | `kloudkart_analytics` (service `db`), database `kloudkart` |
| Feed folder | Docker volume `spark_landing`, at `/opt/kloudkart/landing` inside the containers (not visible in Windows Explorer) |
| Checkpoint | volume `spark_checkpoints`: `/opt/kloudkart/checkpoints/shopper_stream` (the job's memory of where it got to) |
| Job log | `/opt/kloudkart/checkpoints/job.log` (UTC timestamps, one line per batch). Read it: `docker compose exec spark tail -20 /opt/kloudkart/checkpoints/job.log` |
| Spark UI | http://localhost:4050 while the job runs |
| Passwords | only in `.env`. Never paste, print or commit them. |

## 2. Start, stop, check

**Start** (containers first if they are down, then the job):

```
docker compose up -d
docker compose exec -d spark sh -c 'spark-submit /opt/kloudkart/jobs/stream_events.py >> /opt/kloudkart/checkpoints/job.log 2>&1'
```

The first lines in the job log should be `schema ready` and `stream started`.
Starting is always safe: the job creates missing tables and resumes from its checkpoint.
Do not start a second copy while one is running; check first (below).

**Stop:**

```
docker compose exec spark pkill -f stream_events.py
```

Stopping between batches loses nothing. Stopping during a batch is the drill 1
situation: see section 5. Do not `docker compose down -v`, it deletes the database.

**Check:** `python scripts/status.py`. One screen, exit code 0 healthy, 1 lagging, 2 down.

**Feed (this lab only).** In real life the storefront writes the files. Here the generator
runs inside the Spark container, so its CPU counts against the same 2 CPUs:

```
docker compose exec -d spark python3 /opt/kloudkart/event_generator.py --cohort cohort_1 --out /opt/kloudkart/landing --minutes 20 --emit-truth /opt/kloudkart/checkpoints/truth_run.json
```

Running the generator again with the same cohort re-creates the same event ids with
different content. They are stored as separate versions, not dropped, and show up in
`v_event_id_collisions`; do it into a scratch database if you do not want them in the
production tables. A replay (`--replay /opt/kloudkart/landing --out /opt/kloudkart/landing`)
re-sends exact copies and changes nothing.

## 3. Healthy or stuck?

Run `python scripts/status.py` and read four lines.

| Line | Healthy | Not healthy |
|---|---|---|
| job | `running (pid N)` | `NOT RUNNING`: section 5 |
| checkpoint | `nothing pending`, or `IN FLIGHT` for a few seconds | `IN FLIGHT for 30s` or more: the script says `STUCK` |
| freshness | newest file landed a few seconds ago, last commit just after it | a file newer than the last commit and older than 30 s: `LAGGING` |
| recent batches | landed-to-queryable under 30 | a column of rising numbers |

Trust the `checkpoint` line over the `job` line right after a kill: in a rehearsal the
process list still showed the job as running for a second or two after it died, while
the checkpoint line already showed the batch stuck in flight.

A quiet feed is not a fault: with no new files there are no new batches. The test is
always "is there a landed file the database has not caught up with".

If the job is running but lagging:
1. `docker compose exec spark tail -20 /opt/kloudkart/checkpoints/job.log`. A Python or database error is printed there.
2. Open http://localhost:4050. A batch that has run for minutes is a big backlog
   (after an outage or replay) and will finish; leave it.
3. `docker stats --no-stream`: the Spark container near 100% of its 2 CPUs means the
   load is real. Note it, do not raise the limit.
4. If nothing is moving and there is no error, stop and start the job (section 2).
   Nothing is lost by doing so.

## 4. The freshness alert fires

The alert is a separate container, `freshness_alert`, in the `alerts` profile. Start it
with `docker compose --profile alerts up -d`; it also starts the mail catcher. Read the
alerts in the inbox at http://localhost:8025. Its log: `docker compose logs freshness_alert`.
Why it works this way: `decisions/ADR-002-freshness-alert.md`.

**What it means.** The email subject says `ALERT STALE: shopper data is Ns behind
(promise: 30s)`. A landed file, a batch stuck in flight, or a committed batch has taken
more than 30 seconds. You get **one** email for the whole incident, a reminder after 15
minutes if it is still going, and a `RESOLVED` email once it has been clean for 30
seconds. Do not wait for repeats: there are none.

**Who acts:** the on-call analytics engineer. **First step (two minutes):** run
`python scripts/status.py` and read the `job` and `checkpoint` lines.

| status.py says | Do this |
|---|---|
| `job: NOT RUNNING` | section 5 (start it; check the in-flight batch) |
| `batch N IN FLIGHT for 30s` or more, `STUCK` | section 5 |
| job running, `LAGGING`, an error in the job log | read the error, then section 3 |
| job running, `LAGGING`, no error, a large backlog (after an outage or replay) | leave it; the `RESOLVED` email arrives when it catches up |
| `HEALTHY` and the alert is still open | wait 30 s; if it stays open, check `docker compose logs freshness_alert` |

**Do not** raise the CPU or memory limits to make the number go away.

**A job that has died is reported even when the feed is quiet.** The job touches a heartbeat
file every 5 seconds; if it has not for more than 30 seconds the email says "the job has not been
heard from ... it is probably not running". That is also what you will get if you stop the job on
purpose for more than 30 seconds (section 2 stop, a checkpoint change): expect one email and one
"resolved" when you start it again. Rehearsed in `evidence/production/job_down_alert_demo.txt`.

**Silence is not proof of health.** The alert sees stale data and a silent job, not other causes.
If the feed itself stops while the job is running, there are no landed files and no alert (and that
is right: nothing is late). If the `freshness_alert` container
is down, nothing is sent: `docker compose --profile alerts ps` should show it running
(it restarts itself unless stopped on purpose).

**On a brand-new system** the job has not yet created its tables, so the alert reads the missing
ledger as "no batches so far", not as a breach: it stays quiet until files have waited more than
30 seconds for a job that is not running. If you ever see an alert that says it "cannot reach the
database" or "cannot read the landing folder", that is the cause, logged in full by
`docker compose logs freshness_alert`; it means freshness cannot be checked, which is itself a fault.

## 5. The job died (drill 1: killed mid-batch)

What happens to a batch that is cut short: each batch is written in one database
transaction, so after a kill it is either entirely in the database or not at all,
never half. Spark's checkpoint holds the plan for the batch (`offsets/N`) and a
marker when it finished (`commits/N`). A plan with no marker is the batch that was
in flight. Restarting re-runs that batch; because writes ignore anything already
stored, running it twice gives the same result as once.

1. **Confirm and note the time.** `python scripts/status.py` shows `NOT RUNNING`
   and, usually, `batch N IN FLIGHT`. Write down N and the time of the last
   `committed` line in the job log.
2. **Keep the evidence. Delete nothing.** Not the checkpoint, not files in
   the landing volume, not tables. Copy the log out: `docker compose cp spark:/opt/kloudkart/checkpoints/job.log evidence/scratch/job_before_restart.log`.
3. **Record what was in flight:** the files of batch N are listed in
   `/opt/kloudkart/checkpoints/shopper_stream/sources/0/N` in the container. Count them:
   `docker compose exec spark sh -c 'tail -n +2 /opt/kloudkart/checkpoints/shopper_stream/sources/0/N | wc -l'`
   (`tail -n +2` skips the version line on top). **If that file does not exist**, the kill came
   after Spark planned the batch (`offsets/N`) but before it wrote the file list (seen in the
   2026-12-22 rehearsal, `evidence/rehearsal/drill1/`). Do not search for it and do not
   create it: write "file list not written" and carry on. The restart reads every file not yet in
   a finished batch, and step 6 proves nothing was lost.
4. **Restart with the start command from section 2.** Same checkpoint, same folder.
5. **Watch it re-run batch N.** In the log, batch N's `committed` line carries a new
   run id. Two outcomes are possible and both are correct, and both were seen in the
   rehearsal (section 8):
   - the kill came **before** the commit: the database rolled batch N back, so the
     re-run shows `inserted` equal to the batch's rows (rehearsal: 790 of 792 rows,
     2 quarantined) and `ignored` 0 or small;
   - the kill came **after** the commit but before Spark recorded it: the database
     already holds batch N, so the re-run shows `inserted=0` and every row `ignored`
     (rehearsal: 792 ignored). Batch N then appears twice in `ingest_batches`.
6. **Prove it:** `python scripts/reconcile.py` (it copies the feed out of the container).
   Every line must say PASS:
   - "every feed event_id is in raw or quarantine; none invented": read from the files
     and the tables, not from the job's own counts. This is the nothing-lost check.
   - "read == inserted + ignored + quarantined (every batch)": nothing unaccounted for.
   - "scoreboard events == raw_events rows" and "scoreboard revenue == raw purchase
     revenue": the scoreboard agrees with the raw table, so nothing is counted twice.
   - "rows read >= rows in feed" prints `re-read N`. After a kill-after-commit, N is the
     size of the repeated batch (rehearsal: 792). That is expected, not an error.
7. If any line says FAIL, stop and do not restart again or delete anything. Keep the
   output and escalate, with the log and `evidence/scratch/job_before_restart.log`.

## 6. A scoreboard change the checkpoint cannot absorb (drill 2)

The scoreboard is rebuilt from `raw_events` for the minutes each batch touches. It
holds no running state in Spark. So changing how it is aggregated normally means
changing SQL, not touching the checkpoint, and history can be rebuilt from raw rows.

1. **Stop the job** (section 2). Note the time and the newest batch from `status.py`.
2. **Take a before snapshot:** `sh scripts/snapshot_tables.sh > evidence/scratch/before_change.txt`.
3. **Make the change** in `sql/001_schema.sql` (new columns) and
   `sql/002_refresh_scoreboard.sql` (new aggregation). If the change adds a column to an
   existing table, add an `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` to `001_schema.sql`
   so a fresh database and a live one both end up the same.
4. **Rebuild the history for the day so far**, from the raw rows, in one transaction:
   `docker compose exec spark python3 /opt/kloudkart/jobs/rebuild_scoreboard.py`.
   It prints `MATCH` when the scoreboard counts exactly the raw rows.
5. **Decide about the checkpoint** (section 7). Keep it if the job code that reads and
   parses files is unchanged: nothing about the stream's state changed.
6. **Start the job** (section 2).
7. **Prove nothing was double-counted or skipped:** take `sh scripts/snapshot_tables.sh
   > evidence/scratch/after_rebuild.txt` straight after step 4, and compare the
   `raw_events` and `quarantine_events` lines with the before snapshot: they must be
   identical, because a scoreboard change touches no raw data. After the job has run on
   new files, `python scripts/reconcile.py` must still say
   PASS on every line. If the change added a column, also recount it straight from
   `raw_events` for a few minutes and compare with the scoreboard.

## 7. When is it safe to delete the checkpoint?

Deleting the checkpoint makes the job forget which files it has read, so it reads every
file in the folder again. That is harmless exactly when both of these hold:

- **Every file the database should hold is still in the landing volume.** Re-reading
  them re-creates nothing new, because duplicates are ignored. If someone has moved
  or deleted landed files, a deleted checkpoint cannot bring their rows back.
- **The tables are intact and not being rebuilt.** The ignore-duplicates keys live in
  `raw_events` and `quarantine_events`. Never drop or truncate those and delete the
  checkpoint in the same change.

Delete it when the job's own logic changed in a way Spark refuses to resume (it says
so at start, naming the checkpoint). Do it with the job stopped, by moving the folder,
not deleting it, so it can be put back: `docker compose exec spark mv /opt/kloudkart/checkpoints/shopper_stream /opt/kloudkart/checkpoints/shopper_stream.old-<date>`.
Expect a long first batch (up to `MAX_FILES_PER_TRIGGER` files at a time) and
`inserted=0` for everything already stored.

Do **not** delete it to "clear an error" you have not read, or when files have
already been removed from the folder.

Checked in the rehearsal (section 8): with the checkpoint moved aside, the job re-read
all 80 landed files (6,340 rows), inserted nothing, and the raw, quarantine and
scoreboard fingerprints were identical before and after.

## 8. Rehearsing without touching production

To practise any section, point the job at a scratch database and scratch folders inside
the container: `-e PGDATABASE=<scratch db> -e LANDING_DIR=/tmp/<folder> -e CHECKPOINT_DIR=/tmp/<ckpt>`
on the `docker compose exec` line. To reconcile, copy the scratch feed out
(`docker compose cp spark:/tmp/<folder> <host dir>`) and run `scripts/reconcile.py --landing <host dir> --db <scratch db>`.
`scripts/growth_check.py` shows a fully isolated version: its own container, volumes and database.
A rehearsal is labelled as one wherever it is written down. It is never an
instructor drill.

### What has been rehearsed, and what has not

Self-run rehearsals by the author, on scratch databases, not instructor drills and not
followed cold by a second person. Evidence is in `evidence/scratch/`. They ran while the
feed was on the Windows drive; after ADR-004 the commands that read the checkpoint and the
log were changed to go through Docker. I tried each new form once (reading the log,
copying it out, listing a batch's files, moving a checkpoint aside and back, reconciling
from a copy of the volume) but did not repeat the whole drills:

| Rehearsal | File | Result |
|---|---|---|
| Section 5, killed before the commit (fault injected at batch 3) | `rehearsal_drill1.txt` | batch 3 re-ran, all checks PASS |
| Section 5, killed after the commit | `rehearsal_drill1.txt` (case 2) | batch 3 re-ran with 0 inserted, all checks PASS |
| Section 5, a real `kill -9` mid-batch on a live feed on the real stack (2026-12-22) | `evidence/rehearsal/drill1/`, [postmortem.md](postmortem.md) | batch 19 rolled back and re-ran, 9 of 9 reconciliation checks PASS; step 3 had a gap, now fixed |
| Section 6, scoreboard column added, history rebuilt, 20 files after | `rehearsal_drill2.txt` | raw fingerprints identical, new column matches a recount, all checks PASS |
| Section 7, checkpoint moved aside and job restarted | `rehearsal_drill2.txt` | nothing inserted, fingerprints identical |

Not rehearsed: a change to the job's own code that Spark refuses to resume from
(the rehearsed change was in the scoreboard SQL, which holds no checkpoint state); a
checkpoint deleted after landed files were removed (section 7 says this is unsafe, it
was not run). Section 4 was exercised on the live pipeline, not as a rehearsal: the job
was paused and restarted with the section 2 commands and the alert fired and resolved
(`evidence/production/alert_demo.txt`); the job killed with `kill -9` while no files were landing
was reported 34 s later and resolved after the restart (`evidence/production/job_down_alert_demo.txt`,
a self-run rehearsal); the checker container being down was not tried.
The runbook still needs a read-through by someone who has not seen this code.
