-- Improvement beyond the brief: the cart-to-purchase gap, per category, live.
-- Built from the scoreboard, so it is as fresh as the scoreboard and as duplicate-safe.
-- Explained and justified in improvement.md.
--
--   SELECT * FROM v_conversion_live;
--
-- For each category it compares the latest 15 minutes of scoreboard data with the 15
-- minutes before, and shows purchases per 100 cart adds. The window ends at the newest
-- minute on the scoreboard (not the clock), so it also works on a finished test run.
--
-- watch = 'FALLING' when, in both windows, there were at least 30 cart adds and
-- purchases per 100 carts dropped by 30% or more. That is the flash-sale situation Nana
-- described: shoppers filling carts and not checking out. 'quiet' means not enough
-- activity to say. The 30 carts and the 30% are starting points, not tuned values.
--
-- Counts are of events, not of shoppers: one person adding three items counts three
-- carts. Read the figure as a direction, not as an exact conversion rate.
CREATE OR REPLACE VIEW v_conversion_live AS
WITH newest AS (SELECT max(window_start) AS t FROM scoreboard),
cur AS (
    SELECT s.category, sum(s.views) AS views, sum(s.cart_adds) AS carts, sum(s.purchases) AS buys,
           sum(s.purchase_revenue_ghs) AS revenue
    FROM scoreboard s, newest n
    WHERE s.window_start > n.t - interval '15 minutes' AND s.window_start <= n.t
    GROUP BY s.category
),
prev AS (
    SELECT s.category, sum(s.cart_adds) AS carts, sum(s.purchases) AS buys
    FROM scoreboard s, newest n
    WHERE s.window_start > n.t - interval '30 minutes' AND s.window_start <= n.t - interval '15 minutes'
    GROUP BY s.category
)
SELECT c.category,
       c.views                                             AS views_15m,
       c.carts                                             AS cart_adds_15m,
       c.buys                                              AS purchases_15m,
       c.revenue                                           AS revenue_ghs_15m,
       round(100.0 * c.buys / NULLIF(c.carts, 0), 1)       AS purchases_per_100_carts,
       round(100.0 * p.buys / NULLIF(p.carts, 0), 1)       AS purchases_per_100_carts_before,
       CASE WHEN c.carts >= 30 AND p.carts >= 30
                 AND (100.0 * c.buys / c.carts) <= 0.7 * (100.0 * p.buys / NULLIF(p.carts, 0))
            THEN 'FALLING' ELSE 'quiet' END                AS watch
FROM cur c LEFT JOIN prev p USING (category)
ORDER BY c.category;
