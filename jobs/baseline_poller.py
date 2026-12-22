"""Baseline for ADR-003: the simpler design, a plain Python poller with no Spark.

NOT the production pipeline. It exists so "is Spark justified?" is answered by a
measurement and not by reputation: same cleaning rules as jobs/shopper_parse.py,
same tables, same keys, same one-transaction-per-batch write, same scoreboard SQL,
run in the same 2 CPU / 4 GB container through the same load harness.

    docker compose exec spark python3 /opt/kloudkart/jobs/baseline_poller.py

Every POLL_SECONDS it lists the landing folder, reads files it has not seen
(remembered in the table poller_files, so a restart does not re-read them), cleans
and writes them in one transaction. One thread, standard library plus psycopg.

Environment: PG*, LANDING_DIR, SQL_DIR, POLL_SECONDS (default 5), RUN_ID.
"""
from __future__ import annotations

import csv
import hashlib
import io
import os
import re
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from pathlib import Path

import psycopg

LANDING = Path(os.environ.get("LANDING_DIR", "/opt/kloudkart/landing"))
SQL_DIR = Path(os.environ.get("SQL_DIR", "/opt/kloudkart/sql"))
POLL = float(os.environ.get("POLL_SECONDS", "5"))
RUN_ID = os.environ.get("RUN_ID") or uuid.uuid4().hex[:12]
N_FIELDS = 12
LATE_LIMIT = timedelta(hours=int(os.environ.get("LATE_LIMIT_HOURS", "48")))   # ADR-006

EVENT_TYPES = {"view": "view", "pageview": "view", "productview": "view",
               "addtocart": "add_to_cart", "cartadd": "add_to_cart",
               "purchase": "purchase", "checkout": "purchase"}
CATEGORIES = {"phonesandaccessories": "Phones and Accessories", "phones&accessories": "Phones and Accessories",
              "appliances": "Appliances", "fashion": "Fashion", "groceries": "Groceries"}
KEY = re.compile(r"[\s_]")
DIGITS = re.compile(r"^\d{9,13}(\.\d+)?$")
UTC = timezone.utc


def parse_time(text: str) -> datetime | None:
    """Same accepted forms as shopper_parse: epoch (s or ms), 'year-month-day HH:mm:ss',
    'day/month/year HH:mm', ISO 8601 with or without an offset. Naive times are UTC."""
    text = text.strip()
    try:
        if DIGITS.match(text):
            number = float(text)
            return datetime.fromtimestamp(number / 1000 if len(text.split(".")[0]) == 13 else number, UTC)
        for time_format in ("%Y-%m-%d %H:%M:%S", "%d/%m/%Y %H:%M"):
            try:
                return datetime.strptime(text, time_format).replace(tzinfo=UTC)
            except ValueError:
                continue                                     # try the next format
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
    except (ValueError, OverflowError, OSError):
        return None


def parse_price(raw: str, currency: str) -> Decimal | None:
    cleaned = re.sub(r"[^0-9.\-]", "", raw.strip())
    if not cleaned:
        return None
    try:
        price = Decimal(cleaned)
    except InvalidOperation:
        return None
    if currency == "GHp":
        price = price / 100
    return price.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def to_int(text: str) -> int | None:
    try:
        return int(text.strip())
    except ValueError:
        return None


def reject_reasons(event_id: str, event_time: datetime | None, event_type: str | None, category: str | None,
                   quantity: int | None, price: Decimal | None, currency: str, landed: datetime | None) -> list[str]:
    """Every rule the line breaks, in a fixed order; empty when the line is accepted."""
    reasons = []
    if not event_id:
        reasons.append("missing_event_id")
    if event_time is None:
        reasons.append("bad_event_time")
    elif landed is not None and event_time < landed - LATE_LIMIT:
        reasons.append("too_late")
    if event_type is None:
        reasons.append("unknown_event_type")
    if category is None:
        reasons.append("unknown_category")
    if event_type == "purchase":
        if quantity is None or quantity <= 0:
            reasons.append("purchase_bad_quantity")
        if price is None or price <= 0:
            reasons.append("purchase_bad_price")
        if currency not in ("GHS", "GHp"):
            reasons.append("purchase_bad_currency")
    return reasons


def clean(line: str, fields: list[str], landed: datetime | None = None) -> tuple[tuple | None, str | None]:
    """Return (row for raw_events or None, reject reason or None). With `landed` (the file's
    landing time) an event older than LATE_LIMIT is rejected as too_late."""
    if len(fields) < N_FIELDS:
        return None, "short_row"
    event_id = fields[0].strip()
    event_time = parse_time(fields[1])
    event_type = EVENT_TYPES.get(KEY.sub("", fields[6].strip().lower()))
    category = CATEGORIES.get(KEY.sub("", fields[5].strip().lower()))
    quantity, currency = to_int(fields[7]), fields[9].strip()
    price = parse_price(fields[8], currency)
    reasons = reject_reasons(event_id, event_time, event_type, category, quantity, price, currency, landed)
    if reasons:
        return None, "; ".join(reasons)
    event_minute = event_time.replace(second=0, microsecond=0)
    city = fields[11].split(",")[0].strip() or None
    device = fields[10].strip().lower() or None
    session, customer = fields[2].strip() or None, fields[3].strip() or None
    product = to_int(fields[4])
    content = (event_id, event_time.isoformat(), session, customer, product, category, event_type,
               quantity, price, device, city)
    row_hash = hashlib.sha256("\x1f".join(str(value) for value in content).encode()).hexdigest()
    return (event_id, row_hash, event_time, event_minute, session, customer, product, category, event_type,
            quantity, price, currency, device, city), None


INSERT_RAW = """INSERT INTO raw_events (event_id, row_hash, event_time, event_minute, session_id, customer_id,
    product_id, category, event_type, quantity, unit_price_ghs, currency_original, device, city, source_file, landed_at)
    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (event_id, row_hash) DO NOTHING"""
INSERT_QUARANTINE = """INSERT INTO quarantine_events (line_hash, source_file, raw_line, reason, landed_at)
    VALUES (%s,%s,%s,%s,%s) ON CONFLICT (line_hash) DO NOTHING"""
INSERT_LEDGER = """INSERT INTO ingest_batches (run_id, batch_id, files, rows_read, rows_inserted, rows_ignored,
    rows_quarantined, oldest_landed_at) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)"""
MAX_FILES_PER_POLL = 200


@dataclass
class Batch:
    """What one poll read: the cleaned rows, the lines set aside, and the files they came from."""
    raw_rows: dict = field(default_factory=dict)      # (event_id, row_hash) -> row for raw_events
    bad_rows: dict = field(default_factory=dict)      # line_hash -> row for quarantine_events
    file_names: list = field(default_factory=list)
    rows_read: int = 0
    oldest_landed: datetime | None = None


def log(message: str) -> None:
    print(f"{datetime.now(UTC).isoformat(timespec='milliseconds')} run={RUN_ID} {message}", flush=True)


def read_files(new_files: list[os.DirEntry]) -> Batch:
    """Read and clean the given files; an exact repeat inside the batch is kept once."""
    batch = Batch()
    for entry in new_files:
        landed = datetime.fromtimestamp(entry.stat().st_mtime, UTC)
        batch.oldest_landed = landed if batch.oldest_landed is None else min(batch.oldest_landed, landed)
        batch.file_names.append(entry.name)
        for line in Path(entry.path).read_text(encoding="utf-8-sig").splitlines():
            if not line.strip():
                continue
            fields = next(csv.reader(io.StringIO(line)), [])
            if fields and fields[0].strip().lower() == "event_id":
                continue
            batch.rows_read += 1
            row, reason = clean(line, fields, landed)
            if row:
                batch.raw_rows.setdefault((row[0], row[1]), row + (entry.name, landed))
            else:
                line_hash = hashlib.sha256(line.encode()).hexdigest()
                batch.bad_rows.setdefault(line_hash, (line_hash, entry.name, line, reason, landed))
    return batch


def write_batch(connection: psycopg.Connection, batch_id: int, batch: Batch, refresh_sql: str) -> tuple[int, int]:
    """Store a batch in one transaction, as the Spark job does. Returns (rows inserted, lines quarantined)."""
    with connection.transaction():
        cursor = connection.cursor()
        cursor.executemany(INSERT_RAW, list(batch.raw_rows.values()), returning=False)
        inserted = cursor.rowcount
        cursor.executemany(INSERT_QUARANTINE, list(batch.bad_rows.values()), returning=False)
        quarantined = cursor.rowcount
        minutes = sorted({row[3] for row in batch.raw_rows.values()})
        if minutes:
            cursor.execute(refresh_sql, {"minutes": minutes})
        cursor.executemany("INSERT INTO poller_files VALUES (%s) ON CONFLICT DO NOTHING",
                           [(name,) for name in batch.file_names])
        cursor.execute(INSERT_LEDGER, (RUN_ID, batch_id, len(batch.file_names), batch.rows_read, inserted,
                                       batch.rows_read - inserted - quarantined, quarantined, batch.oldest_landed))
    return inserted, quarantined


def main() -> None:
    connection = psycopg.connect(host=os.environ["PGHOST"], port=os.environ["PGPORT"], dbname=os.environ["PGDATABASE"],
                                 user=os.environ["PGUSER"], password=os.environ["PGPASSWORD"])
    connection.execute((SQL_DIR / "001_schema.sql").read_text())
    connection.execute("CREATE TABLE IF NOT EXISTS poller_files (source_file text PRIMARY KEY)")
    connection.commit()
    already_read = {row[0] for row in connection.execute("SELECT source_file FROM poller_files")}
    connection.commit()   # end the implicit transaction the SELECT opened, or every later write sits inside it
    refresh_sql = (SQL_DIR / "002_refresh_scoreboard.sql").read_text()
    batch_id = 0
    log(f"poller started landing={LANDING} every {POLL:g}s, {len(already_read)} files already done")
    while True:
        poll_started = time.monotonic()
        new_files = sorted((entry for entry in os.scandir(LANDING)
                            if entry.is_file() and not entry.name.startswith(".") and entry.name not in already_read),
                           key=lambda entry: entry.name)[:MAX_FILES_PER_POLL]
        if new_files:
            batch = read_files(new_files)
            inserted, quarantined = write_batch(connection, batch_id, batch, refresh_sql)
            already_read.update(batch.file_names)
            log(f"batch={batch_id} files={len(batch.file_names)} read={batch.rows_read} inserted={inserted} "
                f"quarantined={quarantined} took={time.monotonic() - poll_started:.2f}s committed")
            batch_id += 1
        time.sleep(max(0.0, POLL - (time.monotonic() - poll_started)))   # same fixed cadence as the Spark trigger


if __name__ == "__main__":
    main()
