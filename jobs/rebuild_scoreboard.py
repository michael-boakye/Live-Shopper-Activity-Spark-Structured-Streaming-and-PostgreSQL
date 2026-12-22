"""Rebuild the whole scoreboard from raw_events, in one transaction.

    docker compose exec spark python3 /opt/kloudkart/jobs/rebuild_scoreboard.py

Use after a scoreboard definition changes (edit sql/002_refresh_scoreboard.sql
and sql/001_schema.sql first) and with the streaming job STOPPED. It runs the
same refresh statement the stream uses, for every minute present in raw_events,
so the rebuilt history and the live updates cannot disagree. Rows for minutes
with no events are removed. Prints a before/after comparison with raw_events.
"""
from __future__ import annotations

import os
from pathlib import Path

import psycopg

SQL_DIR = Path(os.environ.get("SQL_DIR", "/opt/kloudkart/sql"))


def main() -> None:
    with psycopg.connect(host=os.environ["PGHOST"], port=os.environ["PGPORT"],
                         dbname=os.environ["PGDATABASE"], user=os.environ["PGUSER"],
                         password=os.environ["PGPASSWORD"]) as conn:
        conn.execute((SQL_DIR / "001_schema.sql").read_text())
        before = conn.execute("SELECT count(*) FROM scoreboard").fetchone()[0]
        with conn.transaction():
            conn.execute("DELETE FROM scoreboard")
            minutes = [row[0] for row in conn.execute(
                "SELECT DISTINCT event_minute FROM raw_events ORDER BY 1")]
            conn.execute((SQL_DIR / "002_refresh_scoreboard.sql").read_text(), {"minutes": minutes})
        after, events, raw = conn.execute(
            "SELECT (SELECT count(*) FROM scoreboard),"
            " (SELECT coalesce(sum(views + cart_adds + purchases), 0) FROM scoreboard),"
            " (SELECT count(*) FROM raw_events)").fetchone()
    print(f"scoreboard rows: {before} before, {after} after; "
          f"events counted {events} vs raw_events {raw}: {'MATCH' if events == raw else 'MISMATCH'}")


if __name__ == "__main__":
    main()
