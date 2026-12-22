"""Tests for the cleaning rules in jobs/baseline_poller.py (no Docker, no database).

The same rules are tested for the Spark parser in tests/test_shopper_parse.py; the two are
compared on real data by the parity check recorded in ADR-003. Run from the project
folder:  python -m unittest discover -s tests -v
"""
import csv
import sys
import types
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

sys.modules.setdefault("psycopg", types.ModuleType("psycopg"))     # the module imports it; clean() does not use it
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs"))
import baseline_poller as bp  # noqa: E402

LANDED = datetime(2026, 12, 21, 21, 5, 0, tzinfo=timezone.utc)


def clean(line: str, landed=LANDED):
    return bp.clean(line, next(csv.reader([line])), landed)


def line(**overrides) -> str:
    """One CSV line; any field can be replaced by keyword, e.g. line(event_type="purchase")."""
    fields = dict(event_id="e-1", event_time="2026-12-21 21:02:04", session="s-1", customer="c-1", product="9001",
                  category="Fashion", event_type="view", quantity="1", price="100.00", currency="GHS",
                  device="android", city="Accra")
    fields.update(overrides)
    return ",".join(f'"{value}"' if "," in value else value for value in fields.values())


class EventTypes(unittest.TestCase):
    def test_every_spelling_maps_to_three_types(self):
        want = {"view": "view", "View": "view", "PAGE_VIEW": "view", "product_view": "view",
                "add_to_cart": "add_to_cart", "cart_add": "add_to_cart", "AddToCart": "add_to_cart",
                "purchase": "purchase", "Purchase": "purchase", "PURCHASE": "purchase", "checkout": "purchase"}
        for spelled, canon in want.items():
            row, why = clean(line(event_type=spelled))
            self.assertIsNone(why, spelled)
            self.assertEqual(row[8], canon, spelled)

    def test_unknown_type_is_set_aside_not_dropped(self):
        self.assertEqual(clean(line(event_type="wishlist"))[1], "unknown_event_type")


class Prices(unittest.TestCase):
    def test_pesewas_become_cedis(self):
        row, why = clean(line(event_type="purchase", price="608335", currency="GHp"))
        self.assertIsNone(why)
        self.assertEqual(row[10], Decimal("6083.35"))

    def test_text_prices_are_cleaned(self):
        self.assertEqual(clean(line(event_type="purchase", price="1,240.00"))[0][10], Decimal("1240.00"))
        self.assertEqual(clean(line(event_type="purchase", price="GHS 240.00"))[0][10], Decimal("240.00"))

    def test_a_purchase_with_no_usable_price_is_set_aside(self):
        for bad in ("N/A", "null", ""):
            self.assertEqual(clean(line(event_type="purchase", price=bad))[1], "purchase_bad_price", bad)

    def test_a_view_with_no_price_is_still_a_view(self):
        row, why = clean(line(event_type="view", price="N/A"))
        self.assertIsNone(why)
        self.assertIsNone(row[10])

    def test_purchase_needs_a_known_currency(self):
        self.assertEqual(clean(line(event_type="purchase", currency="USD"))[1], "purchase_bad_currency")


class Quantities(unittest.TestCase):
    def test_purchase_quantity_must_be_positive(self):
        for quantity in ("0", "-1", ""):
            reason = clean(line(event_type="purchase", quantity=quantity))[1]
            self.assertEqual(reason, "purchase_bad_quantity", quantity)

    def test_non_purchase_quantity_is_kept_as_received(self):
        self.assertEqual(clean(line(event_type="view", quantity="-2"))[0][9], -2)


class Times(unittest.TestCase):
    def test_every_format_is_read_as_the_same_instant(self):
        same = datetime(2026, 12, 21, 21, 2, 4, tzinfo=timezone.utc)
        for time_text in ("2026-12-21 21:02:04", "2026-12-21T21:02:04+00:00", "2026-12-21T21:02:04Z",
                          str(int(same.timestamp())), str(int(same.timestamp() * 1000))):
            self.assertEqual(clean(line(event_time=time_text))[0][2], same, time_text)

    def test_day_first_format(self):
        event_time = clean(line(event_time="21/12/2026 21:03"))[0][2]
        self.assertEqual(event_time, datetime(2026, 12, 21, 21, 3, tzinfo=timezone.utc))

    def test_impossible_times_are_set_aside(self):
        for bad in ("not_a_date", "0000-00-00 00:00:00", "2026-13-45 99:99:99", ""):
            self.assertEqual(clean(line(event_time=bad))[1], "bad_event_time", bad)


class LateData(unittest.TestCase):
    def test_late_within_the_limit_is_kept(self):
        row, why = clean(line(event_time="2026-12-20 15:37:32"))          # about 29.5 hours before landing
        self.assertIsNone(why)
        self.assertEqual(row[3], datetime(2026, 12, 20, 15, 37, tzinfo=timezone.utc))   # its own minute

    def test_older_than_the_limit_is_set_aside_with_the_reason(self):
        self.assertEqual(clean(line(event_time="2026-12-18 21:00:00"))[1], "too_late")            # 72 hours

    def test_exactly_at_the_limit_is_kept(self):
        self.assertIsNone(clean(line(event_time="2026-12-19 21:05:00"))[1])                       # exactly 48 hours


class Shape(unittest.TestCase):
    def test_short_rows_are_set_aside(self):
        fields = ["e-1", "2026-12-21 21:02:04", "s-1"]
        self.assertEqual(bp.clean(",".join(fields), fields, LANDED)[1], "short_row")

    def test_an_extra_thirteenth_column_is_ignored(self):
        self.assertIsNone(clean(line() + ",variant_b")[1])

    def test_category_and_city_are_tidied(self):
        row, _ = clean(line(category="phones & accessories", city="Tema, Greater Accra"))
        self.assertEqual((row[7], row[13]), ("Phones and Accessories", "Tema"))

    def test_spelling_does_not_change_the_row_hash(self):
        self.assertEqual(clean(line(event_type="View"))[0][1], clean(line(event_type="view"))[0][1])

    def test_different_content_on_the_same_id_gets_a_different_hash(self):
        self.assertNotEqual(clean(line(product="9001"))[0][1], clean(line(product="9002"))[0][1])


if __name__ == "__main__":
    unittest.main()
