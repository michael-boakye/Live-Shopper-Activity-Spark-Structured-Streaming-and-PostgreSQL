# Memo to Nana

**From:** Michael Boakye, Data Engineering
**Date:** 22 December 2026
**Subject:** Can you watch shoppers live, and trust what you see?

## What I found

**Yes, with three things to settle before the fashion sale.** In a 20-minute test on a real
feed (31,500 actions, 868 purchases worth GHS 1,896,651.70) the slowest update reached your
analyst's database in 20 seconds; in a later test of 3,000 files, 10 seconds. Your limit is
30. Today's feed is about 26 actions a second; three times that with a flash sale on top is
about 160. It held the limit at 640 a second.

The feed is messy. One price format would have made revenue look 2.7 times bigger. Purchases
are written four ways, so a simple count misses nearly half. 101 events share a code with a
different event. Each is handled; see the data findings.

**Re-upload risk: no.** Re-sending files that already arrived changes no figure, in the
stored events or on the scoreboard. Events are recognised by their content, and the
scoreboard is recalculated, never added to. I re-sent about 200 files (15,900 actions,
including 430 purchases worth GHS 915,451) and nothing moved. Exception: an event with the
same code but different details is kept as a separate event.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Live view, under 30 seconds old | Met in tests: slowest update 10 to 20 seconds | Delay report |
| Numbers you can trust, nothing counted twice | Met on the test feed; **not yet checked against Finance** | Data findings |
| Copes with a messy feed | Met: 179 unreadable lines set aside with reasons; 128 late events placed correctly | Data findings |
| Live scoreboard per category | Built; refreshes every few seconds | Delay report |
| Hear from the system, not a shopper | Shown: an email 40 seconds after files began waiting in a deliberate pause, and an all-clear when fixed | Alarm record |
| Proof from a real run | Done | Run records |

## What I recommend

1. **Before the fashion sale:** give me one day's purchase total from Finance; tell me whether
   a "checkout" is a completed purchase (GHS 213,903 depends on it); point the alarm emails at
   a real mailbox.
2. **The system is bigger than you need.** At today's traffic, three times it, and a flash sale
   on top, a much simpler setup also meets the limit with a fraction of the computing power,
   and I tested one that gives identical numbers. You do not have "big data". Use the simpler
   one unless traffic reaches roughly forty times today's; switching later is cheap, because
   the stored data and the scoreboard stay the same.

## What I could not stand behind

- **Finance's figure:** none supplied, so totals match the feed, not Finance.
- **Which event is real** when two share a code (101 cases); and **14 purchases** with
  unreadable prices or quantities, which are in no total.
- **A full day:** I tested about 3,000 files; a day is about 29,000. An early version slowed
  as files piled up and would have missed the limit after roughly an hour; fixed, but not
  tested over a day.
- The alarm goes to a test inbox. The simpler setup is untested for crash recovery. My own
  rehearsals of switching off mid-update gave exact figures; the instructor's drills are
  still to come. Each test ran once.
