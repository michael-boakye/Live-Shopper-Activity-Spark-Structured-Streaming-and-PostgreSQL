# Post-mortem: the job was killed mid-batch (drill 1)

> **This covers a self-run rehearsal on 2026-12-22, not the instructor's drill.** It ran on the real stack with a live feed
> and a real `kill -9`, and the person recovering followed `runbook.md` section 5. That person was
> watching, so the time from alert to first action is shorter than an on-call person's would be.
> It will be replaced by a post-mortem of the instructor's drill when that happens.
> Logs and commands: `evidence/rehearsal/drill1/`. All times are UTC, 2026-12-22.

## Summary

The streaming job was killed while it was writing batch 19. The alert emailed 35 seconds later. The job was
restarted using only the runbook and re-ran batch 19 from its checkpoint. Shopper numbers were behind the
30-second promise for about 57 seconds (worst 81.8 s). Nothing was lost and nothing was counted twice:
all 9 reconciliation checks passed against the feed.

## Timeline

| Time | What happened | Source |
|---|---|---|
| 08:29:15 | Live feed started: 160 files, 12,607 rows over 8 minutes | `timeline.log` |
| 08:31:01 | Batch 18 committed, 4.0 s from landing to queryable | `incident_batches.txt` |
| 08:31:05 | **Job killed** (`kill -9`) with batch 19 planned and batch 18 the last finished | `kill_moment.txt` |
| 08:31:31 | The oldest file waiting for batch 19 passes 30 s old: the promise is broken (worked out from the ledger) | `incident_batches.txt` |
| 08:31:38 | Alert container logs FIRE: the job's heartbeat has been silent for 36 s | `alert_log.txt` |
| 08:31:40 | The alert email is in the mail catcher: "ALERT STALE: shopper data is 36s behind" | `timeline.log` |
| 08:31:42 | `status.py` shows `NOT RUNNING`, batch 19 in flight for 36 s | `timeline.log` |
| 08:31:51 to 08:31:54 | Runbook steps 1 to 3: confirmed down, log copied out, nothing deleted. Step 3 could not list batch 19's files (see below). The database held no batch 19 row, 2,814 raw rows | `timeline.log` |
| 08:31:55 | Runbook step 4: job restarted with the section 2 command | `timeline.log` |
| 08:32:08 | Job log: `stream started`, same checkpoint | `job_before_restart.log` and `timeline.log` |
| 08:32:22 | Batch 19 re-ran: 2 files, 141 rows, 141 inserted, 0 ignored | `incident_batches.txt` |
| 08:32:28 | Batch 20 (26 files that had piled up) committed: caught up, worst delay 81.8 s | `incident_batches.txt` |
| 08:33:08 | Alert clears after three clean checks; "RESOLVED (incident lasted 90s)" email | `alert_log.txt` |
| 08:37:17 | Feed finished. 08:37:50 job caught up, reconciliation run | `reconcile.txt` |

## Detection

The alert noticed 33 seconds after the kill, from the job's heartbeat file going silent. The email was seen
at 35 seconds. Detection cannot be faster than about 30 to 40 seconds by design: the heartbeat limit is
30 s and the alert checks every 10 s (ADR-002). Nobody had to notice by looking at a screen, but in this
rehearsal someone was waiting, so the real time to a first action is longer than the 13 seconds seen here.

## What was in flight, and what happened to it

Batch 19 held 2 files. Spark had written its plan (`offsets/19`) but the job died before commit. Each batch is
one database transaction, so batch 19 was absent from the database (no ledger row, no rows). On restart Spark
re-ran it from the checkpoint: 141 rows read, 141 inserted, none ignored. The other 90 rows the feed
repeats on its own were ignored in other batches, not in this one.

## Effect on Nana's numbers

- **Late, not wrong.** The scoreboard stopped updating from 08:31:05 until 08:32:28. Counts for the minutes
  in that window were behind for up to 81.8 s, and 57 s of that was beyond the 30 s promise (08:31:31 to 08:32:28).
  Two batches (19 and 20) were over 30 s; the other 78 were not (median 5.6 s).
- **Exact afterwards.** 12,607 rows read = 12,446 inserted + 90 ignored + 71 quarantined. No duplicate
  `(event_id, row_hash)` keys. No batch number in the ledger twice. Scoreboard 12,446 events and 827,902.50 GHS
  revenue equal the raw table. Every event id in the feed is in the tables (`reconcile.txt`).

## Contributing factors

These describe what the system allowed to happen.

- **Nothing restarts the job.** It is started by hand with `exec -d`. The compose `restart` setting only restarts the
  container, not a job killed inside it, so the outage lasted until a person acted.
- **Detection is slow by design.** A 30 s limit and 10 s checks mean 30 to 40 s pass before anyone is told.
- **The runbook assumed a file that may not exist.** Step 3 reads `sources/0/N`. A kill right after Spark plans
  a batch happens before that file is written, so the step failed.
- **The alert goes to a local mail catcher only.** In this lab nobody outside this machine would see it.

## What went well

- The one-transaction write: a half-written batch was impossible, so recovery needed no clean-up.
- The alert fired without any files stopping, and sent one email for the whole incident and one on recovery.
- Restart from the same checkpoint re-ran the right batch, and catching up 26 files took 6 s.
- Reconciliation read the feed files and the tables, not the job's own counts, and passed.

## Follow-up actions

| Action | Owner | Status |
|---|---|---|
| Runbook step 3: say what to do when `sources/0/N` is missing | Author of the runbook | Done 2026-12-22 |
| Start the job under something that restarts it on its own, and decide how a deliberate stop is told apart from a crash | Analytics engineer on call | Open, before the fashion sale |
| Point the alert at a mailbox or channel a person watches, not only the local mail catcher | Head of Operations names the recipient; analytics engineer sets it up | Open |
| Have a second person follow `runbook.md` cold on a killed job and time it | Analytics lead | Open |
| Write the post-mortem of the instructor's drill, which supersedes this one | Author | Open |
