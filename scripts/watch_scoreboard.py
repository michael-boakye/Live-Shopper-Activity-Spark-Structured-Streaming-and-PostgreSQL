#!/usr/bin/env python3
"""Print the live scoreboard and the cart-to-purchase watch every few seconds.

Usage: python scripts/watch_scoreboard.py [--every 10] [--once] [--db NAME]

For whoever watches the scoreboard during a promotion. Reads v_conversion_live
(sql/003_live_conversion.sql); needs Docker running. Read-only; prints no secrets.
"""
from __future__ import annotations

import argparse
import time

from kloudkart import psql, run_main

WATCH_QUERY = ("SELECT category, views_15m, cart_adds_15m, purchases_15m, purchases_per_100_carts, "
               "purchases_per_100_carts_before, watch FROM v_conversion_live")
COLUMN_TITLES = ("category", "views", "carts", "buys", "per_100_carts", "before", "watch")


def show(database: str | None) -> None:
    print(time.strftime("\n== %H:%M:%S  last 15 minutes against the 15 before =="))
    rows = psql(WATCH_QUERY, database).splitlines()
    if not rows:
        print("(no scoreboard data yet)")
        return
    print("  ".join(COLUMN_TITLES))
    for row in rows:
        print("  ".join(row.split("|")))


def main() -> int:
    parser = argparse.ArgumentParser(description="Print the live scoreboard and the cart-to-purchase watch.")
    parser.add_argument("--every", type=float, default=10.0, help="seconds between refreshes (default 10)")
    parser.add_argument("--once", action="store_true", help="print once and exit")
    parser.add_argument("--db", help="database name (default: production)")
    args = parser.parse_args()
    if args.every <= 0:
        parser.error("--every must be greater than zero")
    while True:
        show(args.db)
        if args.once:
            return 0
        time.sleep(args.every)


if __name__ == "__main__":
    run_main(main)
