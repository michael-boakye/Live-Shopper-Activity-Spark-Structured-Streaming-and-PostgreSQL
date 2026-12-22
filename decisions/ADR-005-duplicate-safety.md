# ADR-005: Raw events are keyed on their cleaned content and the scoreboard is rebuilt, never added to

- **Status:** Accepted
- **Date:** 2026-12-22
- **Decision owner:** michael-boakye

## Context

Nana's rule is that nothing is counted twice, and she is more afraid of double counting than
of slowness. She wants a plain yes or no on re-upload risk, for raw events and for the
scoreboard alike. The feed makes this hard in three ways (`data_findings.md`):

- **Exact repeats:** 224 rows in the 20-minute run are copies of a row already in the same
  file, and last month's outage re-uploaded a whole afternoon. A replay of 199 files in
  this run held 15,899 rows including 430 purchases worth GHS 915,450.86, 48.3% of the day.
- **Reused ids:** 101 event ids appear twice with different content (different session,
  product, price). They are different events, not repeats, so the id alone cannot be the
  key.
- **A job that can be cut short:** after a kill, a batch is run again.

## Decision

- **Raw events:** the primary key is `(event_id, row_hash)`, where `row_hash` is a SHA-256 of
  the cleaned content (id, time, session, customer, product, category, type, quantity, price,
  device, city). A write is `INSERT ... ON CONFLICT DO NOTHING`. An exact repeat has the same
  key and is ignored; the same id with different content has a different key and is kept.
- **Scoreboard:** it is never incremented. After each batch inserts its raw rows, the job
  recomputes the scoreboard rows for every minute the batch touched, from `raw_events`, and
  overwrites them, in the same transaction.
- **Quarantine:** keyed on the hash of the raw line alone, so a bad line re-sent in a renamed
  file adds nothing.

## Alternatives considered

### Alternative A: Deduplicate on `event_id` alone

- **How it would work:** `event_id` is the primary key.
- **Why it is attractive:** the obvious reading of "an id identifies an event".
- **Why rejected:** 101 ids in this feed carry different events, so the second is dropped
  silently, up to GHS 9,079.64 of purchases and 98 views and cart adds in this run. Nana
  would see a total that is wrong with nothing to explain it.

### Alternative B: Deduplicate on the whole raw line

- **How it would work:** hash the line exactly as it arrived.
- **Why it is attractive:** needs no cleaning rules to decide what a repeat is.
- **Why rejected:** the same event arriving as `View` and `view`, or with the time as epoch
  seconds and as text, would be two events. Hashing the cleaned content makes spelling and
  format differences collapse (tested in `tests/test_shopper_parse.py`).

### Alternative C: Let the streaming engine drop duplicates (`dropDuplicates` with a watermark)

- **How it would work:** state held in the engine's checkpoint remembers recent ids.
- **Why it is attractive:** the textbook streaming answer, nothing stored by me.
- **Why rejected:** the memory is bounded by the watermark, so a repeat that comes later than
  that (a replay of last month's afternoon) is not seen; and the state is lost with the
  checkpoint. The database already holds every key forever.

### Alternative D: A running count per minute, updated by each batch

- **How it would work:** the scoreboard row for a minute is `count = count + new rows`.
- **Why it is attractive:** cheap per batch.
- **Why rejected:** any repeated batch or replay adds again. It is the exact failure Nana
  fears. Recomputing from the stored events cannot add twice.

## Consequences

- **What this buys:** a plain **yes** to "is a re-upload safe?", for raw events and for the
  scoreboard, with evidence rather than reasoning:
  - 199 already-landed files (15,899 rows) re-sent into the live pipeline changed nothing:
    raw events 31,129, quarantine 179, scoreboard 296 rows, and the fingerprint of each
    table identical before and after (`evidence/production/replay_proof.txt`).
  - A batch killed before its commit was run again and stored once; a batch killed after
    its commit was run again and ignored whole: both reconciled (`evidence/scratch/rehearsal_drill1.txt`).
  - Scoreboard events equal raw rows and scoreboard revenue equals raw purchase revenue to
    the cent after every run, including all 26 load steps (`scripts/reconcile.py`).
- **What this costs:** every batch re-reads the raw rows of the minutes it touches. At the
  rates measured (up to 1,280 events/s) that was not the limit (`latency_report.md`). The
  database keeps a key for every event, growing with the feed.
- **What it costs the client if I am wrong:** if a re-upload carries the same id with
  different content, it is stored as a new version, so a real correction and a duplicate look
  alike. If one of each reused-id pair is a damaged copy, the day is over-counted by up to
  GHS 9,079.64 in this run. That is why the clashes are listed in `v_event_id_collisions` for
  someone to check.
- **What would make me revisit this:** a producer that sends corrections meant to replace
  an earlier event (then the key must be the id, with an explicit version); a second job
  writing at the same time (the scoreboard rewrite could briefly overwrite a newer minute); or
  the table growing so large that the recompute slows past the 30-second promise.

## What this survives

- **Re-upload of landed files, exact copies:** yes, proven on the live pipeline.
- **A job killed mid-batch, before or after its commit:** yes, rehearsed twice (my own
  rehearsals, not instructor drills).
- **Late files:** yes, they are placed in their own minute (ADR-006).
- **Not shown:** a re-upload whose content was changed; two jobs running at once; the
  instructor's kill drill.
