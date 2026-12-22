# ADR-006: Place late events in their own minute, up to 48 hours late; set older ones aside

- **Status:** Accepted
- **Date:** 2026-12-22
- **Decision owner:** michael-boakye

## Context

Some events land long after they happened. The brief calls these "files arriving later than
their events suggest" and wants late data handled by a defended threshold. In the production
run (31,129 stored events), measured as landing time minus event time:

| Lateness | Rows |
|---|---|
| Median | 13.7 seconds |
| 30 minutes to 2 hours | **0** |
| 2 to 12 hours | 45 |
| More than 12 hours | 83 (oldest about 30 hours) |

So lateness is not slow delivery: ordinary events land in seconds, and 128 rows (0.4%) are a
separate fault that arrives hours to a day late. They touch 123 past category-minutes and
include 3 purchases worth GHS 4,987.70. Handling them wrongly gives a wrong number either
way: bucketed by arrival they land in today's minutes and misstate both days; thrown away
they lose real revenue.

Because the scoreboard is recomputed from the stored events (ADR-005), it can place an event
in any past minute correctly. What it cannot do is decide for itself that an event is too old
to trust.

## Decision

An event is placed in the minute it happened. If it is **more than 48 hours older than the
file it arrived in**, it is not stored: it is set aside whole in `quarantine_events` with the
reason `too_late`, for a person to look at. The limit is `LATE_LIMIT_HOURS` (default 48), set
in one place in each parser (`jobs/shopper_parse.py`, and `jobs/baseline_poller.py` for the
comparison).

## Alternatives considered

### Alternative A: No limit (what the pipeline did until this decision)

- **How it would work:** any event, however old, is stored and rewrites its past minute.
- **Why it is attractive:** nothing is ever refused; simplest.
- **Why rejected:** a junk or mis-parsed time (an epoch read as 1970, a typo year) would
  silently rewrite history the business may have closed, and Nana's rule is that a day's
  purchases match Finance exactly. A closed day must not change without anyone noticing.

### Alternative B: A short limit such as 2 hours

- **How it would work:** anything more than 2 hours late is set aside.
- **Why it is attractive:** keeps old days frozen almost immediately.
- **Why rejected:** the data has nothing between 30 minutes and 2 hours, but 128 rows between
  2 and 30 hours. A 2-hour limit sets all of them aside, including 3 real purchases
  (GHS 4,987.70), to protect a day that has not closed yet.

### Alternative C: Engine watermark that drops late rows

- **How it would work:** the streaming engine discards events older than a watermark.
- **Why it is attractive:** the standard streaming mechanism.
- **Why rejected:** it discards silently, with no record of what or why, which is the opposite
  of "quarantined, not dropped". It also applies to state the scoreboard no longer keeps.

### Alternative D: Bucket by arrival time

- **How it would work:** count an event in the minute it landed.
- **Why it is attractive:** never touches the past.
- **Why rejected:** yesterday's purchase counted today; neither day matches Finance.

## Consequences

- **What this buys:** every event seen in this feed (all within 30 hours) is kept in its own
  minute; junk dates far in the past are refused and visible; a closed day cannot be rewritten
  by a stray timestamp.
- **What this costs:** the number 48 is a judgement, not something the data gives. It is the
  observed worst case (about 30 hours) plus a margin of about 18 hours. A genuine event older
  than 48 hours (an outage backfill) is set aside and needs someone to release it: the raw
  line is kept whole in `quarantine_events` with its reason. Releasing means raising
  `LATE_LIMIT_HOURS` and re-reading the file; nothing is lost in the meantime.
- **What it costs the client if I am wrong:** if Finance closes a day sooner than 48 hours,
  a late event can still change a closed day for up to two days. If real events arrive later
  than 48 hours, they wait in quarantine, so a day's purchases look short until someone
  releases them.
- **What would make me revisit this:** Finance telling us when it closes a day (the limit
  should be that, not my margin); a feed whose lateness is not capped near 30 hours; or the
  quarantine showing `too_late` rows that turn out to be real.

## What this survives

- **Late events in this feed:** yes, all 128 are kept in their own minute: in the unit tests
  (`tests/test_shopper_parse.py`, `tests/test_baseline_poller.py`: 29.5 hours is kept, exactly
  48 hours is kept, 72 hours is set aside as `too_late`) and in the production run, where
  the scoreboard still equals the raw table.
- **In a live run with the limit on:** the from-scratch run (`evidence/production/clean_run/steps.txt`)
  kept all 128 rows that landed more than 30 minutes late (the worst about 30 hours), set aside
  none as `too_late`, and reconciled.
- **Not shown:** an event older than 48 hours arriving in a live run (the feed has none); what
  Finance's close time is.
