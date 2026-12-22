"""Tests for the cart-to-purchase watch (sql/003_live_conversion.sql).

Needs Docker with the database container running; skipped otherwise. It creates a
throwaway database, loads the real schema and view, inserts synthetic scoreboard rows
with a known pattern, and checks which categories the view flags. Run from the project
folder:  python -m unittest discover -s tests -v
"""
import subprocess
import unittest
from pathlib import Path

DB_CTR = "kloudkart_analytics"
DATABASE = "kloudkart_test_conv"
ROOT = Path(__file__).resolve().parents[1]


def psql(database: str, sql: str, stdin: str | None = None) -> str:
    script = 'psql -U "$POSTGRES_USER" -d "$0" -v ON_ERROR_STOP=1 -At -F "|" -q' + ("" if stdin else ' -c "$1"')
    cmd = ["docker", "exec", "-i", DB_CTR, "sh", "-c", script, database]
    if not stdin:
        cmd.append(sql)
    result = subprocess.run(cmd, input=stdin, capture_output=True, text=True)
    if result.returncode:
        raise RuntimeError(result.stderr.strip()[:300])
    return result.stdout.strip()


def docker_ready() -> bool:
    result = subprocess.run(["docker", "exec", DB_CTR, "true"], capture_output=True)
    return result.returncode == 0


@unittest.skipUnless(docker_ready(), "database container is not running")
class ConversionWatch(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        psql("postgres", f"DROP DATABASE IF EXISTS {DATABASE}")
        psql("postgres", f"CREATE DATABASE {DATABASE}")
        for filename in ("001_schema.sql", "003_live_conversion.sql"):
            psql(DATABASE, "", stdin=(ROOT / "sql" / filename).read_text(encoding="utf-8"))
        # newest minute is 12:30. Current window = (12:15, 12:30], before = (12:00, 12:15].
        rows = [
            # category, minute, views, carts, buys
            ("Phones and Accessories", "12:10", 400, 100, 40),   # before: 40 purchases per 100 carts
            ("Phones and Accessories", "12:25", 500, 120, 20),   # now: 16.7 per 100: a collapse
            ("Fashion", "12:10", 300, 100, 25),
            ("Fashion", "12:25", 310, 100, 24),                  # steady
            ("Appliances", "12:10", 200, 100, 30),
            ("Appliances", "12:25", 220, 100, 24),               # down 20%: not enough
            ("Groceries", "12:10", 90, 10, 5),
            ("Groceries", "12:25", 90, 10, 1),                   # collapsed but only 10 carts: too quiet to say
            ("Fashion", "12:30", 5, 0, 0),                        # puts the newest minute at 12:30
        ]
        values = ",".join(f"('{category}', '2026-12-22 {minute}+00', {views}, {carts}, {buys}, {buys * 100})"
                          for category, minute, views, carts, buys in rows)
        psql(DATABASE, "INSERT INTO scoreboard (category, window_start, views, cart_adds, purchases, "
                       f"purchase_revenue_ghs) VALUES {values}")
        view_rows = psql(DATABASE, "SELECT category, cart_adds_15m, purchases_per_100_carts, "
                                   "purchases_per_100_carts_before, watch FROM v_conversion_live")
        cls.result = {row.split("|")[0]: row.split("|") for row in view_rows.splitlines()}

    @classmethod
    def tearDownClass(cls):
        psql("postgres", f"DROP DATABASE IF EXISTS {DATABASE}")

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


if __name__ == "__main__":
    unittest.main()
