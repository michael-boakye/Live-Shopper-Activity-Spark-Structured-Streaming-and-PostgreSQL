# Data findings — Kloud Kart

## Summary

The shopper feed is messy in ways that would each, uncaught, put Nana's revenue number
wrong. Measured on the production run (cohort `cohort_1`, 20 minutes, 399 files, 31,538
rows, 868 purchases worth **GHS 1,896,651.70**):

- A price in pesewas (`GHp`) read as cedis would overstate revenue by **GHS 3.23 million**
  (170%): 11 purchases carry it.
- Purchases are spelled four ways. A report that counts `purchase` exactly would **miss 412 of
  868 purchases (47.5%, GHS 879,029.50)**.
- A replay of an afternoon (the re-upload incident) would have **double-counted 430
  purchases, GHS 915,450.86 (48.3% of the run)**. It was caught: 15,899 re-sent rows changed
  nothing.
- 14 purchase lines are unusable (bad price or quantity, impossible time). Their value is
  unknowable, so they sit in quarantine and are not in any total.
- 101 event ids are reused for different events, so deduplicating on the id alone would
  silently lose real events.

Every row is accounted for (table below), and the totals reconcile exactly: purchase
revenue computed separately from the files (868 purchases, GHS 1,896,651.70) equals the
database. **Nothing here has been checked against Finance's own figure: none was supplied**
(see "Could not verify"). Numbers come from `scripts/findings_numbers.py` and
`evidence/production/findings_numbers.json`; the feed was profiled first with
`scripts/profile_landing.py`.

## Reconciliation

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Rows in the 399 feed files (headers excluded) | 31,538 | | matches the generator's manifest and the job's ledger exactly |
| Less: lines that cannot be accepted (quarantined, kept whole) | 31,359 | −179 | 89 impossible or blank timestamps, 78 truncated rows, 6 purchases with a bad quantity, 6 purchases with a bad price |
| Less: exact re-sends of a row already stored | 31,129 | −230 | 224 accepted rows repeated inside one file, plus 6 quarantined lines repeated |
| **Rows in `raw_events`** | **31,129** | | 31,028 distinct event ids plus 101 extra versions on reused ids |
| of which views / cart adds / purchases | 26,197 / 4,064 / 868 | | after normalising 12 spellings to 3 types |
| Events counted on the scoreboard | 31,129 | 0 | scoreboard events equal raw rows |
| Purchase revenue on the scoreboard | GHS 1,896,651.70 | 0 | equals raw purchase revenue to the cent |

After a replay of 199 already-landed files (15,899 rows): raw 31,129, quarantine 179, scoreboard
296 rows: all identical (`evidence/production/replay_proof.txt`).

## Findings, ranked by risk

### F-01: Prices in pesewas — Severity: Critical

- **What it is:** some rows carry currency `GHp` and a price 100 times larger than the
  same product's cedi price (a GHS 6,083.35 item reads 608,335).
- **How I detected it:** the currency column has three values, `GHS`, `GHp` and blank (blank
  only occurs on truncated rows); unit prices reach 608,335 although the largest
  price in cedis is 6,083.35; the same product's `GHp` price is exactly 100 times its `GHS`
  price (checked on four products).
- **Scale:** 364 rows in the feed (362 stored); 11 distinct purchases, GHS 32,616.45 once
  converted.
- **Effect on the client's number:** read as cedis they would add GHS 3,261,645.00 instead of
  32,616.45: revenue overstated by **GHS 3,229,028.55**, from 1,896,651.70 to 5,125,680.25.
- **What I did about it:** divide by 100, round half up to two places, keep the original
  currency in `currency_original`.
- **Residual risk:** "GHp means pesewas, 100 to the cedi" is my reading, supported by the
  price ratios but not confirmed by the web team. Any other currency code on a purchase is
  quarantined, not guessed.

### F-02: The purchase event has four spellings (and so do the others) — Severity: Critical

- **What it is:** event types arrive as `purchase`, `Purchase`, `PURCHASE` and `checkout`;
  views as `view`, `View`, `PAGE_VIEW`, `product_view`; cart adds as `add_to_cart`,
  `cart_add`, `AddToCart`.
- **How I detected it:** counting the distinct values of the type column.
- **Scale:** of 893 purchase rows in the feed only 468 are spelled `purchase`; of 26,463 view
  rows 13,081 (49%) are spelled `view`; of 4,104 cart-add rows 2,425 (59%) are `add_to_cart`.
- **Effect on the client's number:** a count of `event_type = 'purchase'` would miss **412
  of 868 distinct purchases (47.5%), GHS 879,029.50 of 1,896,651.70 (46.3%)**. The scoreboard
  would show about half the views.
- **What I did about it:** map every spelling to three canonical types (ignoring case,
  spaces and underscores); an unknown type is quarantined, not dropped.
- **Residual risk:** a new spelling is quarantined until added; the quarantine count shows it.

### F-03: Is `checkout` a purchase? — Severity: High (an assumption I could not confirm)

- **What it is:** 124 distinct purchase rows are spelled `checkout`, which the generator
  lists among the purchase spellings. A checkout could also be a started, unpaid checkout.
- **How I detected it:** the spelling list (F-02).
- **Scale:** 124 rows, GHS 213,902.60.
- **Effect on the client's number:** if checkouts are not completed purchases, revenue is
  overstated by 11.3%.
- **What I did about it:** counted them as purchases, in one place in the code
  (`jobs/shopper_parse.py`) so the choice is easy to reverse.
- **Residual risk:** open until the web team or Finance says what `checkout` means.

### F-04: Duplicate rows and the afternoon re-upload — Severity: High (caught)

- **What it is:** the same row sent again. 224 rows in this feed are exact copies of a row
  already in the same file. Separately, last month's outage re-uploaded an afternoon's files.
- **How I detected it:** identical lines; and by replaying the generator's re-upload on the
  live run.
- **Scale:** 224 exact repeats, all within a single file, 9 of them purchases (GHS 7,418.07).
  The replay re-sent 199 files, 15,899 rows, containing **430 purchases worth GHS 915,450.86**.
- **Effect on the client's number:** uncaught, the repeats add 0.4% and the replay would add
  **48.3%** to the day's purchases: exactly the double-counting Nana fears most.
- **What I did about it:** raw events are keyed on `(event_id, row_hash)`, where the hash
  covers the cleaned content; a repeat has the same key and is ignored. The scoreboard is
  rebuilt from the raw table, not incremented. Proven, not claimed: after the replay the
  raw, quarantine and scoreboard tables have identical fingerprints
  (`evidence/production/replay_proof.txt`).
- **Residual risk:** a re-upload whose content differs from the original is not a repeat: it
  is stored as a new version (see F-05).

### F-05: The same event id on different events — Severity: High

- **What it is:** 101 event ids appear twice with different content: different session,
  product, price and often a different time. They are different events, not repeats.
- **How I detected it:** counting distinct content per event id; spotted first in the
  3-minute profile.
- **Scale:** 101 ids; 3 purchase rows among them, GHS 9,079.64.
- **Effect on the client's number:** deduplicating on `event_id` alone would silently drop
  one event of each pair, up to GHS 9,079.64 of purchases and 98 views and cart adds.
- **What I did about it:** keep both, key on the content hash, and list them in
  `v_event_id_collisions`.
- **Residual risk:** I cannot tell which version is real. If one of each pair is a damaged
  copy, the day is overcounted by up to that amount; if both are real, nothing is wrong.

### F-06: Purchase lines with no usable price, quantity or time — Severity: High (unrecoverable)

- **What it is:** purchases with a quantity of zero or below (8 rows, 6 distinct lines), no
  usable price (`N/A`, `null`, blank: 6 lines), or an impossible time (2 lines).
- **How I detected it:** validation of each purchase on arrival.
- **Scale:** 14 distinct lines. Their revenue is unknowable.
- **Effect on the client's number:** counted at a guessed price or a negative quantity they
  would distort revenue (7 purchase rows have a negative quantity); dropped silently, Finance
  would see a gap with no explanation.
- **What I did about it:** quarantined whole with the reason, never guessed or dropped.
- **Residual risk:** the 14 need chasing with the web team: they are real purchases whose
  value this system cannot know. Of the 78 truncated rows, 31 hide their event type, so
  some could be purchases too (the 47 readable ones are not).

### F-07: Late events — Severity: Medium

- **What it is:** events that land long after they happened: 45 rows 2 to 12 hours late and
  83 over 12 hours, the oldest from 2026-12-20 15:37 landing the next evening (about 30
  hours).
- **How I detected it:** landing time minus event time; there are none between 30 minutes
  and 2 hours, so these are a distinct fault, not slow delivery.
- **Scale:** 128 rows, including 3 purchases (GHS 4,987.70), touching 123 category-minutes
  of the past.
- **Effect on the client's number:** bucketed by arrival time they would land in today's
  minutes and misstate both days; a scoreboard that only adds would miss the earlier minutes.
- **What I did about it:** bucket by event time and recompute every minute a batch touches,
  so a late row corrects the minute it belongs to.
- **Residual risk:** an event more than 48 hours older than its file is now set aside as
  `too_late` instead of stored (`decisions/ADR-006-late-data.md`); 48 is my judgement (the worst
  case seen is about 30 hours) and Finance's closing time is unknown.

### F-08: Rows the job cannot read: truncated lines and impossible times — Severity: Medium

- **What it is:** 78 rows cut off mid-line (4 to 11 fields instead of 12) and 89 rows with a
  blank, `not_a_date`, `0000-00-00 00:00:00` or `2026-13-45 99:99:99` time.
- **How I detected it:** counting fields per row; parsing every timestamp.
- **Scale:** 167 distinct lines (78 truncated plus 89 bad times). Two of the 89 are purchases,
  counted again in F-06 with the 12 purchase lines that failed on quantity or price.
- **Effect on the client's number:** a crash on the first bad row stops the whole feed;
  silently dropped they are invisible.
- **What I did about it:** quarantined whole, with the reason, in `quarantine_events`; the job
  keeps running.
- **Residual risk:** quarantined lines are not recovered automatically; someone has to read
  them.

### F-09: Four timestamp formats — Severity: Medium

- **What it is:** event time arrives as `2026-12-21 21:02:04` (25,113 rows, no offset), epoch
  seconds or milliseconds (1,721), ISO 8601 with offset (4,073) and `21/12/2026 21:03`
  (515, no seconds).
- **How I detected it:** pattern counts on the time column.
- **Effect on the client's number:** rows in the unparsed formats cannot be placed in a
  minute, so a per-minute scoreboard would be wrong or empty for them.
- **What I did about it:** parse all four; a time with no offset is read as UTC; the
  `dd/mm/yyyy` form is read day first.
- **Residual risk:** two assumptions (UTC; day first). Evidence for UTC: the median gap
  between an event's time and its landing is 13.7 seconds and no stored event is dated more
  than 5 minutes after it landed. Day-first is consistent with every date in this feed, all of which are the 20th
  to the 21st, so none is ambiguous here.

### F-10: Files that break a strict reader: no header, and an extra column — Severity: Low

- **What it is:** 9 files have no header line; 6 files carry an unlisted `ab_variant` column
  (477 rows with 13 fields).
- **How I detected it:** comparing each file's first line to the expected header and counting
  fields.
- **Effect on the client's number:** a reader that always treats line 1 as a header drops
  one event per headerless file (9 events: 7 views, 2 cart adds, no purchases); a strict
  12-column reader rejects or misaligns the 477 rows.
- **What I did about it:** read every line as data, skip only a line that is the header, and
  read the first 12 fields.
- **Residual risk:** an extra column inserted in the middle, not appended, would shift
  fields; the checks would send those rows to quarantine.

### F-11: Spelling and tidiness: categories, cities, quantities — Severity: Low

- **What it is:** 128 rows with a wrong-case category (`fashion`, `phones & accessories`,
  `PHONES AND ACCESSORIES`, ...) plus trailing spaces (not counted); 72 rows with `, Greater Accra` stuck
  on any city (including `Lagos, Greater Accra`); 167 views and cart adds with a zero or
  negative quantity.
- **Effect on the client's number:** category splits (one category counted as two) on the
  scoreboard; quantities do not change counts or revenue for views and carts.
- **What I did about it:** map categories to the four real ones; keep the text before the
  comma for cities; keep non-purchase quantities as received.
- **Residual risk:** none that changes a total. The quantity values on views are meaningless
  data, left as received on purpose.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| File numbering starts at `000002` | Looks like file `000001` is missing | Every run of this generator starts at 2, with no gap after it; the 399 files match the manifest exactly |
| Events dated the day before | Looks like a corrupt clock | Real, late events (F-07): the pattern is a clean gap, not noise |
| Purchases of quantity 2, 3 or 5 | Looks like an error | Plausible multi-item orders; only zero or negative quantities are rejected |
| 12 spellings of 3 event types | Looks like 12 different events | Same three events spelled differently (F-02) |
| Duplicate rows inside one file | Looks like a producer bug | Exact re-sends; harmless once keyed on content (F-04) |

## Could not verify

- **Finance's number.** Nana's rule is that a day's purchases match Finance exactly. No Finance
  figure was provided, so every total here reconciles to the feed, not to Finance.
- **Which version of a reused event id is real** (F-05), and **what `checkout` means** (F-03).
- **That `GHp` is pesewas** (F-01) and **that a time with no offset is UTC** (F-09): both
  fit the data, neither confirmed.
- **Blank customer ids.** 42% of every event type, including 363 of 868 purchases (41.8%),
  have no customer. It looks like guest browsing and guest checkout, but the rate is the
  same for every type, which is also what random loss would look like. It changes no count
  or revenue total; it matters for any per-customer analysis.
- **Lagos.** 3,164 rows (10.2%) are from Lagos, the same share as each Ghanaian city. A
  Ghana-based shop with a tenth of its traffic from Nigeria may be right or may not.
- **The 14 unusable purchases (F-06),** and 31 truncated rows whose event type is missing.
- **How stable these faults are.** One cohort. A second, independent 20-minute run (the final
  from-scratch run, `evidence/production/clean_run/findings_numbers.json`) reproduced the same
  counts for every fault above: 9 headerless files, 6 extra-column files, 224 exact repeats, 101
  reused ids, 11 pesewa purchases (the same GHS 3,229,028.55 overstatement), 124 `checkout`
  purchases and 128 late rows. Only the feed's length differed, so the totals did: 400 files and
  31,657 rows, 869 purchases worth GHS 1,898,897.17. A longer run or a flash sale may behave
  differently.
