"""Tests for the cart-to-purchase watch (sql/003_live_conversion.sql).

Needs Docker with the database container running; skipped otherwise. It creates a
throwaway database, loads the real schema and view, inserts synthetic scoreboard rows
with a known pattern, and checks which categories the view flags. Run from the project
folder:  python -m unittest discover -s tests -v
"""
import re
import subprocess
import sys
import unittest
from datetime import datetime, timedelta, timezone

import support

sys.path.insert(0, str(support.PROJECT_ROOT / "scripts"))
from kloudkart import DB_CONTAINER, psql  # noqa: E402

DATABASE = "kloudkart_test_conv"
VIEW_SQL = (support.PROJECT_ROOT / "sql" / "003_live_conversion.sql").read_text(encoding="utf-8")
# the view compares two windows of this length; read it from the view so the test follows a change
WINDOW = timedelta(minutes=int(re.search(r"interval '(\d+) minutes'", VIEW_SQL).group(1)))
NEWEST = datetime(2026, 12, 22, 12, 30, tzinfo=timezone.utc)
NOW_SAMPLE = NEWEST - WINDOW / 2             # inside the current window
BEFORE_SAMPLE = NEWEST - WINDOW * 3 / 2      # inside the window before it

# category, price in GHS, then (views, cart adds, purchases) in the earlier window and in the current one
SCENARIOS = {
    "Phones and Accessories": (150.25, (400, 100, 40), (500, 120, 20)),   # 40 per 100 carts down to 16.7: a collapse
    "Fashion": (89.90, (300, 100, 25), (310, 100, 24)),                   # steady
    "Appliances": (1210.00, (200, 100, 30), (220, 100, 24)),              # down 20%: not enough to flag
    "Groceries": (12.35, (90, 10, 5), (90, 10, 1)),                       # collapsed but only 10 carts: too quiet to say
}


def database_ready() -> bool:
    return subprocess.run(["docker", "exec", DB_CONTAINER, "true"], capture_output=True).returncode == 0


def scoreboard_rows() -> str:
    rows = []
    for category, (price, before, now) in SCENARIOS.items():
        for minute, (views, carts, buys) in ((BEFORE_SAMPLE, before), (NOW_SAMPLE, now)):
            rows.append(f"('{category}', '{minute.isoformat()}', {views}, {carts}, {buys}, {buys * price:.2f})")
    rows.append(f"('Fashion', '{NEWEST.isoformat()}', 5, 0, 0, 0)")    # puts the newest minute exactly at NEWEST
    return ",".join(rows)


@unittest.skipUnless(database_ready(), "database container is not running")
class ConversionWatch(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        psql(f"DROP DATABASE IF EXISTS {DATABASE}", "postgres")
        psql(f"CREATE DATABASE {DATABASE}", "postgres")
        psql((support.PROJECT_ROOT / "sql" / "001_schema.sql").read_text(encoding="utf-8"), DATABASE)
        psql(VIEW_SQL, DATABASE)
        psql("INSERT INTO scoreboard (category, window_start, views, cart_adds, purchases, purchase_revenue_ghs) "
             f"VALUES {scoreboard_rows()}", DATABASE)
        view_rows = psql("SELECT category, cart_adds_15m, purchases_per_100_carts, purchases_per_100_carts_before, "
                         "watch, revenue_ghs_15m FROM v_conversion_live", DATABASE)
        cls.result = {row.split("|")[0]: row.split("|") for row in view_rows.splitlines()}

    @classmethod
    def tearDownClass(cls):
        psql(f"DROP DATABASE IF EXISTS {DATABASE}", "postgres")

    def test_the_collapsing_category_is_flagged(self):
        self.assertEqual(self.result["Phones and Accessories"][4], "FALLING")

    def test_a_steady_category_is_quiet(self):
        self.assertEqual(self.result["Fashion"][4], "quiet")

    def test_a_small_dip_is_not_flagged(self):
        self.assertEqual(self.result["Appliances"][4], "quiet")      # 30% -> 24% is a 20% fall, under the 30% bar

    def test_too_few_carts_is_never_flagged(self):
        self.assertEqual(self.result["Groceries"][4], "quiet")       # 10 carts is not enough to say anything

    def test_the_ratio_is_purchases_per_100_carts(self):
        phones = self.result["Phones and Accessories"]
        self.assertEqual((phones[2], phones[3]), ("16.7", "40.0"))

    def test_revenue_adds_up_prices_of_the_current_window_only(self):
        for category, (price, _, (_, _, buys)) in SCENARIOS.items():
            self.assertEqual(float(self.result[category][5]), round(buys * price, 2), category)


if __name__ == "__main__":
    unittest.main()
