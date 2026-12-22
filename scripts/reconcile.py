#!/usr/bin/env python3
"""Reconcile the feed against the database, row for row. Read-only.

Usage: python scripts/reconcile.py [--landing HOST_DIR] [--truth MANIFEST.json] \
           [--run-id RUN] [--db NAME] [--container ID]

By default the feed folder is copied out of the Spark container, where it lives on a
Docker volume (ADR-004). --landing reads a folder on the host instead (older runs).
The landing folder is the feed. --truth (the generator's --emit-truth file, written
when the generator finishes) adds a cross-check that the folder itself is complete;
leave it out during a live incident, when no manifest exists yet.

Checks, each printed PASS or FAIL:
  1. (with --truth) every file in the manifest is in the landing folder, and no others
  2. (with --truth) rows in the landing folder == rows in the manifest
  3. every event_id in the feed files is in raw_events or quarantine_events,
     and nothing in the tables is absent from the feed     [nothing lost, nothing invented]
     (read straight from the files and the tables, not from the job's ledger)
  4. rows read >= rows in the feed (a replayed batch is read twice and ignored once)
  5. read == inserted + ignored + quarantined, every batch [nothing unaccounted]
  6. raw_events rows == sum of inserted; quarantine rows == sum of quarantined
  7. scoreboard event total == raw_events rows             [scoreboard agrees]
  8. scoreboard revenue == raw purchase revenue            [Finance's number]
Then landed-to-queryable percentiles per batch. Needs Docker; it never reads .env.
Exit code 0 if every check passes, 1 if any fails, 2 if the environment is not as expected.
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import re
import tempfile
from pathlib import Path

from kloudkart import psql, run, run_main, spark_container

CONTAINER_LANDING = "/opt/kloudkart/landing"
HEADER_FIRST_FIELD = "event_id"


def feed_rows(landing: Path) -> tuple[int, set[str], set[str]]:
    """Return (data rows, file names, event ids) for every finished file in the folder."""
    row_count, file_names, event_ids = 0, set(), set()
    for path in sorted(landing.iterdir()):
        if not path.is_file() or path.name.startswith("."):   # skip files still being written
            continue
        file_names.add(path.name)
        lines = list(csv.reader(io.StringIO(path.read_text(encoding="utf-8-sig"))))
        data_rows = [fields for fields in lines if fields and fields[0] != HEADER_FIRST_FIELD]
        row_count += len(data_rows)
        event_ids.update(fields[0].strip() for fields in data_rows)
    return row_count, file_names, event_ids


def ledger_totals(where: str, database: str | None) -> dict:
    read, inserted, ignored, quarantined, batches, files = (int(value) for value in psql(
        "SELECT coalesce(sum(rows_read),0), coalesce(sum(rows_inserted),0), coalesce(sum(rows_ignored),0), "
        f"coalesce(sum(rows_quarantined),0), count(*), coalesce(sum(files),0) FROM ingest_batches {where}",
        database).split("|"))
    unbalanced = int(psql(
        f"SELECT count(*) FROM ingest_batches {where + ' AND' if where else 'WHERE'} "
        "rows_read <> rows_inserted + rows_ignored + rows_quarantined", database))
    return {"read": read, "inserted": inserted, "ignored": ignored, "quarantined": quarantined,
            "batches": batches, "files": files, "unbalanced_batches": unbalanced}


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Reconcile the feed against the database, row for row.")
    parser.add_argument("--truth", type=Path, help="generator manifest (optional)")
    parser.add_argument("--landing", type=Path, help="host folder; default: copy the feed out of the container")
    parser.add_argument("--container", help="container whose landing volume is the feed (default: the Spark service)")
    parser.add_argument("--run-id", help="limit the ledger to one job run (default: all runs)")
    parser.add_argument("--db", help="database name (default: the production database); for rehearsals")
    arguments = parser.parse_args()
    if arguments.run_id and not re.fullmatch(r"[A-Za-z0-9_-]{1,40}", arguments.run_id):
        parser.error("--run-id may only contain letters, digits, '-' and '_'")
    return arguments


def table_counts(database: str | None) -> dict:
    return {
        "stored_ids": set(psql("SELECT event_id FROM raw_events UNION "
                               "SELECT trim(split_part(raw_line, ',', 1)) FROM quarantine_events",
                               database).splitlines()),
        "raw": int(psql("SELECT count(*) FROM raw_events", database)),
        "quarantine": int(psql("SELECT count(*) FROM quarantine_events", database)),
        "scoreboard_events": int(psql(
            "SELECT coalesce(sum(views + cart_adds + purchases), 0) FROM scoreboard", database)),
        "scoreboard_revenue": psql("SELECT coalesce(sum(purchase_revenue_ghs), 0) FROM scoreboard", database),
        "raw_revenue": psql("SELECT coalesce(sum(quantity * unit_price_ghs), 0) FROM raw_events "
                            "WHERE event_type = 'purchase'", database),
    }


def manifest_checks(truth: Path, feed_files: set[str], feed_row_count: int) -> list[tuple[str, bool, str]]:
    manifest_files = json.loads(truth.read_text(encoding="utf-8"))["files"]
    manifest_names = {entry["file"] for entry in manifest_files}
    manifest_rows = sum(entry["rows"] for entry in manifest_files)
    return [
        ("files in manifest == files in landing folder", manifest_names == feed_files,
         f"{len(manifest_names)} vs {len(feed_files)}"),
        ("rows in landing folder == rows in manifest", feed_row_count == manifest_rows,
         f"{feed_row_count} vs {manifest_rows}"),
    ]


def table_checks(feed_ids: set[str], feed_row_count: int, totals: dict, tables: dict) -> list[tuple[str, bool, str]]:
    missing, invented = feed_ids - tables["stored_ids"], tables["stored_ids"] - feed_ids
    ledger_balances = (totals["unbalanced_batches"] == 0 and
                       totals["read"] == totals["inserted"] + totals["ignored"] + totals["quarantined"])
    return [
        ("every feed event_id is in raw or quarantine; none invented", not missing and not invented,
         f"{len(feed_ids)} ids in feed; missing from tables {len(missing)}, not in feed {len(invented)}"),
        ("rows read >= rows in feed (re-reads of a replayed batch are fine)", totals["read"] >= feed_row_count,
         f"read {totals['read']}, feed {feed_row_count}, re-read {totals['read'] - feed_row_count}"),
        ("read == inserted + ignored + quarantined (every batch)", ledger_balances,
         f"{totals['read']} = {totals['inserted']} + {totals['ignored']} + {totals['quarantined']}; "
         f"bad batches {totals['unbalanced_batches']}"),
        ("raw_events rows == sum inserted", tables["raw"] == totals["inserted"],
         f"{tables['raw']} vs {totals['inserted']}"),
        ("quarantine rows == sum quarantined", tables["quarantine"] == totals["quarantined"],
         f"{tables['quarantine']} vs {totals['quarantined']}"),
        ("scoreboard events == raw_events rows", tables["scoreboard_events"] == tables["raw"],
         f"{tables['scoreboard_events']} vs {tables['raw']}"),
        ("scoreboard revenue == raw purchase revenue", tables["scoreboard_revenue"] == tables["raw_revenue"],
         f"{tables['scoreboard_revenue']} vs {tables['raw_revenue']}"),
    ]


def print_latency(where: str, database: str | None) -> None:
    batches, median, p95, worst, over_limit = psql(
        "SELECT count(*), round(percentile_cont(0.5) WITHIN GROUP (ORDER BY landed_to_queryable_s)::numeric, 1), "
        "round(percentile_cont(0.95) WITHIN GROUP (ORDER BY landed_to_queryable_s)::numeric, 1), "
        "round(max(landed_to_queryable_s)::numeric, 1), count(*) FILTER (WHERE landed_to_queryable_s > 30) "
        f"FROM v_batch_latency {where}", database).split("|")
    print(f"latency per batch (oldest file in batch -> committed): n={batches} p50={median}s p95={p95}s "
          f"worst={worst}s batches_over_30s={over_limit}")


def main() -> int:
    arguments = parse_arguments()
    scratch = None
    landing = arguments.landing
    if landing is None:
        scratch = tempfile.TemporaryDirectory(prefix="kk_feed_")
        run("docker", "cp", f"{arguments.container or spark_container()}:{CONTAINER_LANDING}/.", scratch.name)
        landing = Path(scratch.name)
    feed_row_count, feed_files, feed_ids = feed_rows(landing)
    where = f"WHERE run_id = '{arguments.run_id}'" if arguments.run_id else ""   # validated above
    totals = ledger_totals(where, arguments.db)

    checks = manifest_checks(arguments.truth, feed_files, feed_row_count) if arguments.truth else []
    checks += table_checks(feed_ids, feed_row_count, totals, table_counts(arguments.db))
    for name, passed, detail in checks:
        print(f"{'PASS' if passed else 'FAIL'}  {name}  [{detail}]")
    print(f"batches={totals['batches']} files_in_ledger={totals['files']}")
    print_latency(where, arguments.db)
    return 0 if all(passed for _, passed, _ in checks) else 1


if __name__ == "__main__":
    run_main(main)
