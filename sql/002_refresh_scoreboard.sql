-- Recompute the scoreboard for the minutes a batch touched.
-- Run by the job in the SAME transaction as the raw_events insert.
-- Parameter: %(minutes)s is an array of timestamptz, the distinct event_minute
-- values in the batch (including late rows that belong to earlier minutes).
--
-- The counts are rebuilt from raw_events and overwrite the stored row, so
-- running this twice for the same minutes gives the same result: no increment,
-- nothing to double-count. Only minutes with at least one event get a row.
INSERT INTO scoreboard
       (category, window_start, views, cart_adds, purchases, purchase_revenue_ghs, refreshed_at)
SELECT category,
       event_minute,
       count(*) FILTER (WHERE event_type = 'view'),
       count(*) FILTER (WHERE event_type = 'add_to_cart'),
       count(*) FILTER (WHERE event_type = 'purchase'),
       coalesce(sum(quantity * unit_price_ghs) FILTER (WHERE event_type = 'purchase'), 0),
       clock_timestamp()
FROM raw_events
WHERE event_minute = ANY (%(minutes)s)
GROUP BY category, event_minute
ON CONFLICT (category, window_start) DO UPDATE
   SET views                = EXCLUDED.views,
       cart_adds            = EXCLUDED.cart_adds,
       purchases            = EXCLUDED.purchases,
       purchase_revenue_ghs = EXCLUDED.purchase_revenue_ghs,
       refreshed_at         = EXCLUDED.refreshed_at;
