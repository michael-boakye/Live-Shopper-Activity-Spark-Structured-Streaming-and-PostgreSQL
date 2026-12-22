#!/usr/bin/env python3
"""Numbers behind data_findings.md, computed from the feed files and the database.

Usage: python scripts/findings_numbers.py --landing ./landing_prod \
           --truth evidence/production/truth_run1.json --out evidence/production/findings_numbers.json

Reads only the files named in the generator's manifest (the original feed, not later
replays) and uses the cleaning rules in jobs/baseline_poller.py (identical output to the
Spark job on the development feed) to size what each problem would do to revenue if it
went uncaught. Its revenue total is cross-checked against the database, so the database
must hold the run the manifest describes. Read-only.
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import re
import sys
import types
from collections import Counter, defaultdict
from decimal import Decimal
from pathlib import Path

from kloudkart import psql, run_main

sys.modules.setdefault("psycopg", types.ModuleType("psycopg"))   # the poller imports it; only clean() is used here
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs"))
import baseline_poller as poller  # noqa: E402

CLEAN_FIELD_COUNT = 12
TIMESTAMP_SHAPES = {            # name -> pattern; a value matching none is "other"
    "epoch": r"^\d{9,13}(\.\d+)?$",
    "space (no offset)": r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$",
    "ISO with offset": r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?[+-]\d{2}:\d{2}$",
    "dd/mm/yyyy hh:mm": r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$",
}


def timestamp_shape(value: str) -> str:
    value = value.strip()
    if not value:
        return "blank"
    for name, pattern in TIMESTAMP_SHAPES.items():
        if re.match(pattern, value):
            return name
    return "other"


def revenue(record: dict) -> Decimal:
    return Decimal(record["quantity"]) * record["price"]


def total_revenue(records: list[dict]) -> Decimal:
    return sum((revenue(record) for record in records), Decimal(0))


def new_tally() -> dict:
    return {"rows": 0, "headerless_files": 0, "extra_column_files": 0, "thirteen_field_rows": 0,
            "reasons": Counter(), "spellings": {"view": Counter(), "add_to_cart": Counter(), "purchase": Counter()},
            "timestamp_formats": Counter(), "quantity_not_positive": Counter(), "category_variants": Counter(),
            "currencies": Counter(), "blank_customer": Counter(), "cities": Counter(),
            "seen_lines": Counter(), "hashes_by_id": defaultdict(set), "accepted": {}, "purchase_rejects": Counter()}


def tally_file_header(found: dict, lines: list[str]) -> None:
    if lines and lines[0].split(",")[0].strip().lower() != "event_id":
        found["headerless_files"] += 1
    elif lines and len(next(csv.reader([lines[0]]))) > CLEAN_FIELD_COUNT:
        found["extra_column_files"] += 1


def tally_row(found: dict, line: str, fields: list[str]) -> None:
    """Count one data row: its shapes and spellings, why it is rejected if it is, else what is accepted."""
    found["rows"] += 1
    found["thirteen_field_rows"] += len(fields) == CLEAN_FIELD_COUNT + 1
    row, reason = poller.clean(line, fields)
    if len(fields) < CLEAN_FIELD_COUNT:
        found["reasons"]["short_row"] += 1
        return
    found["timestamp_formats"][timestamp_shape(fields[1])] += 1
    spelled = fields[6].strip()
    canonical = poller.EVENT_TYPES.get(poller.KEY.sub("", spelled.lower()))
    if canonical:
        found["spellings"][canonical][spelled] += 1
    quantity = poller.to_int(fields[7])
    if quantity is None or quantity <= 0:
        kind = "blank" if quantity is None else ("zero" if quantity == 0 else "negative")
        found["quantity_not_positive"][f"{canonical or '?'}:{kind}"] += 1
    if fields[5].strip() not in poller.CATEGORIES.values():
        found["category_variants"][fields[5]] += 1
    found["cities"][fields[11]] += 1
    found["currencies"][fields[9].strip() or "(blank)"] += 1
    if not fields[3].strip():
        found["blank_customer"][canonical or "?"] += 1
    if reason:
        for part in reason.split("; "):
            found["reasons"][part] += 1
        if canonical == "purchase":
            found["purchase_rejects"][reason] += 1
        return
    found["seen_lines"][line] += 1
    found["hashes_by_id"][row[0]].add(row[1])
    found["accepted"].setdefault((row[0], row[1]), {
        "event_type": canonical, "spelled": spelled, "quantity": row[9], "price": row[10], "currency": row[11]})


def read_feed(landing: Path, file_names: list[str]) -> dict:
    """Walk every line of the manifest's files once and collect what the findings need."""
    found = new_tally()
    for file_name in file_names:
        lines = (landing / file_name).read_text(encoding="utf-8-sig").splitlines()
        tally_file_header(found, lines)
        for line in lines:
            if not line.strip():
                continue
            fields = next(csv.reader(io.StringIO(line)), [])
            if fields and fields[0].strip().lower() == "event_id":
                continue
            tally_row(found, line, fields)
    return found


def exact_repeats(seen_lines: Counter) -> tuple[int, int, Decimal]:
    """(repeated lines, repeated purchase lines, revenue those purchases would double-count)."""
    repeats, purchase_repeats, purchase_revenue = 0, 0, Decimal(0)
    for line, times in seen_lines.items():
        if times < 2:
            continue
        repeats += times - 1
        row, _ = poller.clean(line, next(csv.reader([line])))
        if row and row[8] == "purchase":
            purchase_repeats += times - 1
            purchase_revenue += (times - 1) * Decimal(row[9]) * row[10]
    return repeats, purchase_repeats, purchase_revenue


def database_figures() -> dict:
    late_purchases = psql("SELECT count(*), coalesce(sum(quantity*unit_price_ghs),0) FROM raw_events "
                          "WHERE event_type='purchase' AND landed_at - event_time > interval '30 minutes'")
    return {
        "raw_rows": int(psql("SELECT count(*) FROM raw_events")),
        "purchase_rows": int(psql("SELECT count(*) FROM raw_events WHERE event_type='purchase'")),
        "purchase_revenue_ghs": psql("SELECT coalesce(sum(quantity*unit_price_ghs),0) FROM raw_events WHERE event_type='purchase'"),
        "quarantine_rows": int(psql("SELECT count(*) FROM quarantine_events")),
        "quarantine_by_reason": dict(line.split("|") for line in psql(
            "SELECT reason, count(*) FROM quarantine_events GROUP BY 1 ORDER BY 2 DESC").splitlines()),
        "colliding_event_ids": int(psql("SELECT count(*) FROM v_event_id_collisions")),
        "late_rows_over_30min": int(psql("SELECT count(*) FROM raw_events WHERE landed_at - event_time > interval '30 minutes'")),
        "late_purchases_over_30min": late_purchases,
        "latest_lateness_hours": psql("SELECT round(max(extract(epoch FROM landed_at - event_time))/3600) FROM raw_events"),
        "future_dated_rows": int(psql("SELECT count(*) FROM raw_events WHERE event_time > landed_at + interval '5 minutes'")),
        "ghp_rows_in_db": int(psql("SELECT count(*) FROM raw_events WHERE currency_original='GHp'")),
        "cities": psql("SELECT city, count(*) FROM raw_events GROUP BY 1 ORDER BY 2 DESC").replace("\n", "; "),
        "customers_blank_by_type": psql("SELECT event_type, count(*) FILTER (WHERE customer_id IS NULL), count(*) "
                                        "FROM raw_events GROUP BY 1 ORDER BY 1").replace("\n", "; "),
    }


def build_figures(found: dict, file_names: list[str], database: dict) -> dict:
    purchases = [record for record in found["accepted"].values() if record["event_type"] == "purchase"]
    pesewa_purchases = [record for record in purchases if record["currency"] == "GHp"]
    odd_spelling = [record for record in purchases if record["spelled"] != "purchase"]
    checkout = [record for record in purchases if record["spelled"].strip().lower() == "checkout"]
    colliding_ids = {event_id for event_id, hashes in found["hashes_by_id"].items() if len(hashes) > 1}
    colliding_purchases = [record for (event_id, _), record in found["accepted"].items()
                           if event_id in colliding_ids and record["event_type"] == "purchase"]
    repeats, purchase_repeats, repeat_revenue = exact_repeats(found["seen_lines"])
    revenue_from_files = total_revenue(purchases)
    pesewa_revenue = total_revenue(pesewa_purchases)

    figures = {
        "files": len(file_names), "rows_in_feed": found["rows"], "headerless_files": found["headerless_files"],
        "files_with_extra_column": found["extra_column_files"], "rows_with_13_fields": found["thirteen_field_rows"],
        "rows_rejected_by_reason_from_files": dict(found["reasons"]),
        "event_type_spellings": {kind: dict(spellings) for kind, spellings in found["spellings"].items()},
        "timestamp_formats": dict(found["timestamp_formats"]), "quantity_not_positive": dict(found["quantity_not_positive"]),
        "category_variants": dict(found["category_variants"]), "currency": dict(found["currencies"]),
        "blank_customer_by_type_from_files": dict(found["blank_customer"]),
        "city_variants_with_suffix": {city: count for city, count in found["cities"].items() if "," in city},
        "accepted_distinct": len(found["accepted"]), "exact_duplicate_lines": repeats,
        "exact_duplicate_purchases": purchase_repeats, "exact_duplicate_purchase_revenue_ghs": str(repeat_revenue),
        "purchase_rows_distinct": len(purchases), "purchase_revenue_ghs_from_files": str(revenue_from_files),
        "ghp_purchases": len(pesewa_purchases), "ghp_purchase_revenue_ghs": str(pesewa_revenue),
        "ghp_revenue_if_uncaught_ghs": str(pesewa_revenue * 100), "ghp_overstatement_ghs": str(pesewa_revenue * 99),
        "purchases_with_non_exact_spelling": len(odd_spelling),
        "purchases_with_non_exact_spelling_revenue_ghs": str(total_revenue(odd_spelling)),
        "checkout_purchases": len(checkout), "checkout_revenue_ghs": str(total_revenue(checkout)),
        "colliding_ids_from_files": len(colliding_ids), "purchase_rows_on_colliding_ids": len(colliding_purchases),
        "revenue_on_colliding_ids_ghs": str(total_revenue(colliding_purchases)),
        "purchases_rejected": dict(found["purchase_rejects"]), "database": database,
        "cross_check": {"purchase_revenue_files": str(revenue_from_files), "purchase_revenue_db": database["purchase_revenue_ghs"],
                        "purchase_rows_files": len(purchases), "purchase_rows_db": database["purchase_rows"],
                        "match": str(revenue_from_files) == database["purchase_revenue_ghs"] and len(purchases) == database["purchase_rows"]},
    }
    return figures


def main() -> int:
    parser = argparse.ArgumentParser(description="Numbers behind data_findings.md.")
    parser.add_argument("--landing", type=Path, required=True, help="host folder holding the feed files")
    parser.add_argument("--truth", type=Path, required=True, help="the generator's --emit-truth manifest")
    parser.add_argument("--out", type=Path, help="write the JSON here as well as printing it")
    arguments = parser.parse_args()
    file_names = [entry["file"] for entry in json.loads(arguments.truth.read_text(encoding="utf-8"))["files"]]
    figures = build_figures(read_feed(arguments.landing, file_names), file_names, database_figures())
    text = json.dumps(figures, indent=2)
    if arguments.out:
        arguments.out.write_text(text, encoding="utf-8")
    print(text)
    return 0 if figures["cross_check"]["match"] else 1


if __name__ == "__main__":
    run_main(main)
