# Improvement beyond the brief: a live cart-to-purchase watch

## The problem it solves

The story that started this project is that last month's flash sale on phone accessories had
shoppers adding to their carts and not checking out, a clear sign the discount was not
enough, and nobody saw it in time. The brief asks for a live scoreboard of views, cart adds
and purchases per category. A scoreboard shows the three numbers. It does not tell the person
watching it that **carts are filling and purchases are not**, which is the thing that mattered.
Someone would have to watch two columns for every category and notice a ratio change by eye,
during a promotion.

## What I built

- **`v_conversion_live`** (`sql/003_live_conversion.sql`): a view over the scoreboard. For each
  category it compares the latest 15 minutes with the 15 before and shows **purchases per
  100 cart adds** for both. It marks the category `FALLING` when, in both windows, there were
  at least 30 cart adds and the ratio dropped by 30% or more. Otherwise it says `quiet`.
  It is built from the scoreboard, so it is as fresh as the scoreboard and as safe against
  duplicates.
- **`scripts/watch_scoreboard.py`:** prints that view every 10 seconds (or once with
  `--once`), for whoever watches during a promotion.
- The job applies the view when it starts, so a clean setup has it without a manual step.

It is shown on real data and on test data (`evidence/production/improvement_demo.txt`):

- **On the real feed** all four categories read `quiet`, with 19 to 22 purchases per 100 carts.
  This is expected: the generator's feed has no cart surge in it.
- **On test data with a known surge** (`tests/test_conversion_view.py`, 5 tests pass) a category
  whose ratio fell from 40 to 16.7 per 100 carts is flagged `FALLING`; a steady category, a
  20% dip, and a category with only 10 carts are not.

## What it is worth to Nana

It turns "someone might notice" into one word on one line. In the flash sale she described,
the signal was there in the numbers: carts rising, purchases not. With this, the person
watching the scoreboard sees `FALLING` against Phones and Accessories while the sale is still
running and can act on the discount, instead of reading about it the next morning. That is the
whole reason she wanted a live feed, and she answers for the trial if it fails.

I have **not measured how quickly it would have caught last month's sale**, because I do not
have that sale's data. The windows are 15 minutes, so the earliest it can speak is when a
15-minute stretch has gone bad against the one before it. That delay is the price of not
reacting to every wobble.

## What it cost

- **Small:** one view (about 30 lines of SQL once the comments are set aside), one 48-line
  script and one test file with five tests. No new tables, no new container, no change to the
  pipeline's writes. The view reads, it never writes.
- **Two numbers I did not tune:** 30 cart adds and a 30% drop are starting points. Too tight
  and it cries wolf in quiet hours; too loose and it misses a slow decline. They need a week of
  real sale data to set.
- **It counts events, not shoppers.** A person adding three items counts three carts, and a
  purchase of three items counts once. Read the ratio as a direction, not as an exact
  conversion rate.
- **It only watches carts and purchases.** A drop in views, or a category with few carts, says
  nothing here. It does not send an email: it is shown when someone runs
  `scripts/watch_scoreboard.py` or queries the view, so a `FALLING` nobody is looking at goes
  unseen. The risk is accepted because the brief asks for a scoreboard to be watched during a
  promotion; the freshness alert (ADR-002) is the only thing that pushes.
