"""Tests for the Spark parser (jobs/shopper_parse.py), and its parity with the plain
Python cleaning rules (jobs/baseline_poller.py). Runs inside the Spark container:

    docker compose exec spark spark-submit /opt/kloudkart/tests/test_shopper_parse.py

Each case is a raw line fed through the real parser in a local Spark session. The parity
test feeds the same lines to both implementations and requires the same decision and the
same cleaned values, so a rule changed in one place and not the other fails here.
"""
import csv
import sys
import unittest
from datetime import datetime, timezone
from decimal import Decimal

try:
    from pyspark.sql import SparkSession
except ImportError:
    raise unittest.SkipTest("needs Spark: run this file inside the container (see the module docstring)")

sys.path.insert(0, "/opt/kloudkart/jobs")

import baseline_poller as bp  # noqa: E402
import shopper_parse as sp  # noqa: E402

LANDED = datetime(2026, 12, 21, 21, 5, 0)     # session time zone is UTC


def line(**overrides) -> str:
    """One CSV line; any field can be replaced by keyword, e.g. line(event_type="purchase")."""
    fields = dict(event_id="e-1", event_time="2026-12-21 21:02:04", session="s-1", customer="c-1", product="9001",
                  category="Fashion", event_type="view", quantity="1", price="100.00", currency="GHS",
                  device="android", city="Accra")
    fields.update(overrides)
    return ",".join(f'"{value}"' if "," in value else value for value in fields.values())


CASES = {
    "plain view": line(),
    "View spelling": line(event_type="View"),
    "PAGE_VIEW": line(event_type="PAGE_VIEW"),
    "product_view": line(event_type="product_view"),
    "cart_add": line(event_type="cart_add"),
    "AddToCart": line(event_type="AddToCart"),
    "Purchase": line(event_type="Purchase"),
    "checkout": line(event_type="checkout"),
    "PURCHASE": line(event_type="PURCHASE"),
    "unknown type": line(event_type="wishlist"),
    "pesewas": line(event_type="purchase", price="608335", currency="GHp"),
    "comma price": line(event_type="purchase", price="1,240.00"),
    "text price": line(event_type="purchase", price="GHS 240.00"),
    "N/A price on purchase": line(event_type="purchase", price="N/A"),
    "null price on view": line(event_type="view", price="null"),
    "bad currency on purchase": line(event_type="purchase", currency="USD"),
    "zero qty purchase": line(event_type="purchase", quantity="0"),
    "negative qty purchase": line(event_type="purchase", quantity="-1"),
    "negative qty view": line(event_type="view", quantity="-2"),
    "epoch seconds": line(event_time="1797886924"),
    "epoch millis": line(event_time="1797886924000"),
    "iso offset": line(event_time="2026-12-21T21:02:04+00:00"),
    "day first": line(event_time="21/12/2026 21:03"),
    "not_a_date": line(event_time="not_a_date"),
    "zeros": line(event_time="0000-00-00 00:00:00"),
    "month 13": line(event_time="2026-13-45 99:99:99"),
    "blank time": line(event_time=""),
    "late 29h": line(event_time="2026-12-20 15:37:32"),
    "too late 72h": line(event_time="2026-12-18 21:00:00"),
    "exactly 48h": line(event_time="2026-12-19 21:05:00"),
    "short row": "e-1,2026-12-21 21:02:04,s-1,,9001",
    "13th column": line() + ",variant_b",
    "category tidy": line(category="phones & accessories"), "city suffix": line(city="Tema, Greater Accra"),
    "unknown category": line(category="Toys"),
}


class SparkParser(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[1]").appName("test-parse")
                     .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "1")
                     .config("spark.ui.enabled", "false").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        rows = [(text, f"{i:03d}.csv", LANDED) for i, text in enumerate(CASES.values())]
        lines = cls.spark.createDataFrame(rows, "line string, source_file string, landed_at timestamp")
        cls.out = {row["source_file"]: row.asDict() for row in sp.parse(lines).collect()}
        cls.by_name = {name: cls.out[f"{i:03d}.csv"] for i, name in enumerate(CASES)}

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def case(self, name):
        return self.by_name[name]

    def test_header_and_blank_lines_are_not_data(self):
        lines = self.spark.createDataFrame(
            [("event_id,event_time,session_id", "h.csv", LANDED), ("   ", "h.csv", LANDED), (line(), "h.csv", LANDED)],
            "line string, source_file string, landed_at timestamp")
        self.assertEqual(sp.parse(lines).count(), 1)

    def test_every_spelling_maps_to_a_type(self):
        for name, want in (("View spelling", "view"), ("PAGE_VIEW", "view"), ("product_view", "view"),
                           ("cart_add", "add_to_cart"), ("AddToCart", "add_to_cart"),
                           ("Purchase", "purchase"), ("checkout", "purchase"), ("PURCHASE", "purchase")):
            self.assertEqual(self.case(name)["event_type"], want, name)
            self.assertIsNone(self.case(name)["reject_reason"], name)

    def test_unknown_type_and_category_are_set_aside(self):
        self.assertEqual(self.case("unknown type")["reject_reason"], "unknown_event_type")
        self.assertEqual(self.case("unknown category")["reject_reason"], "unknown_category")

    def test_prices(self):
        self.assertEqual(self.case("pesewas")["unit_price_ghs"], Decimal("6083.35"))
        self.assertEqual(self.case("comma price")["unit_price_ghs"], Decimal("1240.00"))
        self.assertEqual(self.case("text price")["unit_price_ghs"], Decimal("240.00"))
        self.assertEqual(self.case("N/A price on purchase")["reject_reason"], "purchase_bad_price")
        self.assertIsNone(self.case("null price on view")["reject_reason"])
        self.assertEqual(self.case("bad currency on purchase")["reject_reason"], "purchase_bad_currency")

    def test_quantities(self):
        self.assertEqual(self.case("zero qty purchase")["reject_reason"], "purchase_bad_quantity")
        self.assertEqual(self.case("negative qty purchase")["reject_reason"], "purchase_bad_quantity")
        self.assertEqual(self.case("negative qty view")["quantity"], -2)

    def test_every_time_format_is_the_same_instant(self):
        want = datetime(2026, 12, 21, 21, 2, 4)
        for name in ("plain view", "epoch seconds", "epoch millis", "iso offset"):
            self.assertEqual(self.case(name)["event_time"], want, name)
        self.assertEqual(self.case("day first")["event_time"], datetime(2026, 12, 21, 21, 3))

    def test_impossible_times_are_set_aside(self):
        for name in ("not_a_date", "zeros", "month 13", "blank time"):
            self.assertEqual(self.case(name)["reject_reason"], "bad_event_time", name)

    def test_late_data_limit(self):
        self.assertIsNone(self.case("late 29h")["reject_reason"])
        self.assertIsNone(self.case("exactly 48h")["reject_reason"])
        self.assertEqual(self.case("too late 72h")["reject_reason"], "too_late")
        self.assertEqual(self.case("late 29h")["event_minute"], datetime(2026, 12, 20, 15, 37))

    def test_shape(self):
        self.assertEqual(self.case("short row")["reject_reason"], "short_row")
        self.assertIsNone(self.case("13th column")["reject_reason"])
        self.assertEqual(self.case("category tidy")["category"], "Phones and Accessories")
        self.assertEqual(self.case("city suffix")["city"], "Tema")

    def test_spelling_does_not_change_the_hash_but_content_does(self):
        self.assertEqual(self.case("View spelling")["row_hash"], self.case("plain view")["row_hash"])
        self.assertNotEqual(self.case("plain view")["row_hash"], self.case("category tidy")["row_hash"])

    def test_parity_with_the_plain_python_rules(self):
        """The Spark parser and the baseline poller must agree on every case."""
        landed = LANDED.replace(tzinfo=timezone.utc)
        for name, text in CASES.items():
            row, why = bp.clean(text, next(csv.reader([text])), landed)
            spark_row = self.case(name)
            self.assertEqual(spark_row["reject_reason"], why, f"{name}: reason")
            if row:
                compared = ("category", "event_type", "quantity", "unit_price_ghs", "city")
                spark_values = tuple(spark_row[column] for column in compared)
                self.assertEqual(spark_values, (row[7], row[8], row[9], row[10], row[13]), f"{name}: cleaned values")
                self.assertEqual(spark_row["event_time"].replace(tzinfo=timezone.utc), row[2], f"{name}: time")


if __name__ == "__main__":
    unittest.main(verbosity=2)
