# ADR-002: Alert from a separate container, one email per incident, cleared after 30 clean seconds

- **Status:** Accepted
- **Date:** 2026-12-21
- **Decision owner:** michael-boakye

## Context

Nana wants to hear from the system, not from a shopper, when shopper data stops being
fresh, and an alert that fires every minute of a flash sale is as useless as none. The
promise being watched is 30 seconds from a file landing to its rows being queryable. A
person has to receive it somewhere they would see it, know who acts, and know what to
do first.

## Decision

Run a small checker (`jobs/freshness_alert.py`) in its own container, outside the
streaming job. Every 10 seconds it measures the oldest landed file the database cannot
yet contain, the age of any batch stuck in flight, the slowest batch committed since
its last check, and the time since the job's heartbeat file was last touched (the job
writes it every 5 seconds from a thread that dies with the process, so a killed job is
seen even when no files are landing). If any is over 30 seconds it emails the mail catcher once, repeats at
most every 15 minutes, and sends a "resolved" email only after three clean checks in a
row (30 seconds).

## Alternatives considered

### Alternative A: Raise the alert from inside the streaming job

- **How it would work:** the job checks its own batch time and emails when it is over 30 s.
- **Why it is attractive:** no extra container, no extra code path to keep running.
- **Why rejected:** a job that hangs or dies, which is the case that matters most, sends
  nothing. A batch that never finishes never reports its own slowness.

### Alternative B: Email on every slow batch, with no state

- **How it would work:** each batch over 30 s sends an email.
- **Why it is attractive:** simplest to build, no state to get wrong.
- **Why rejected:** during a flash sale with batches hovering around 30 s this sends
  dozens of emails an hour. People stop reading them, which fails the brief's "useless as
  none" test. A unit test (`tests/test_freshness_alert.py`) feeds ten minutes of lag
  flapping across the limit and asserts exactly one notice.

### Alternative C: Log line only

- **How it would work:** write `ALERT` to the job log; someone watches the log.
- **Why it is attractive:** acceptable under the brief, nothing to run.
- **Why rejected:** nobody reads a log file at 2 a.m., so this is an assertion that
  someone would see it, not a channel they would. Kept as a secondary record: every notice
  is also logged with a timestamp.

### Alternative D: A database trigger or scheduled query

- **How it would work:** PostgreSQL itself checks the age of the newest row.
- **Why it is attractive:** lives next to the data.
- **Why rejected:** the failure to catch is a landed file that is absent from the database,
  and the database cannot see the landing folder. It would also need an extension that
  the unmodified PostgreSQL 16 image does not provide.

## Consequences

- **What this buys:** the alert survives the job being hung or dead, tells a person what
  to do first, and sends one email per incident. It is tested without Docker (10 unit
  tests) and shown on a real run (`evidence/production/alert_demo.txt`).
- **What this costs:** one more container (0.25 CPU, 128 MB, outside the Spark container's
  2 CPU / 4 GB), and detection is not instant: up to 30 s plus one 10 s check interval,
  so a breach is announced 30 to 40 s after the file landed. A single slow batch that
  was already over 30 s is announced at its next check.
- **What it costs the client if I am wrong:** if the checker container is down, nothing
  is sent and the silence looks like health. If the threshold were too tight, the on-call
  would learn to ignore the email. If the "clear" rule were too eager, an incident would
  appear to end and restart, and send a second email.
- **What would make me revisit this:** an incident the alert missed; more than one email
  per incident in practice; moving off the mail catcher to a real mail or chat service
  (only the address and the send function change); or a second feed with a different
  promise.

## What this survives

Measured on the live pipeline, 2 CPU / 4 GB Spark container, 2026-12-21 (UTC):

| Time | Event |
|---|---|
| 22:29:48 | job paused with the runbook stop command |
| 22:29:54 | replayed files begin landing |
| 22:30:34 | **alert fired**: "39s behind (promise: 30s)", 99 files waiting |
| 22:32:21 | still one email after about 110 s of continuous breach |
| 22:32:28 | job restarted with the runbook start command |
| 22:34:39 | **resolved email**: "incident lasted 245s" |

The replay was exact duplicates, and the raw, quarantine and scoreboard fingerprints were
identical before and after. The 245 s is the pause plus the backlog the job then worked
through (299 files), not the alert's own delay.

- **A brand-new system:** the first from-scratch run (2026-12-22, `evidence/production/clean_run_final.log`
  and the run before it) found a false alarm. On a fresh stack the job had not yet created its tables,
  the alert read the missing ledger as "database unreachable" and emailed `ALERT STALE ... 31s behind`
  at 02:19:53, which cleared itself when the job started at 02:20:23. It is fixed: a missing ledger now
  means "no batches yet" (files that then wait over 30 s are still reported), only a database that
  cannot be reached counts as unreachable, and each such case is logged with the full message and not
  just an error name. `tests/test_freshness_alert.py` (20 tests) covers it, and the next from-scratch
  run sent no email.

Not shown: the checker container being down; the mail server being unreachable (the code
retries on the next check, but no test or run exercised it); the database being
unreachable (the code treats that as a breach, untested); and a real flash sale, where
the hovering behaviour has so far been tested only as a state-machine unit test.
