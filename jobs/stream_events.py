"""Kloud Kart live shopper activity: files in the landing folder -> PostgreSQL.
(Or, with SOURCE=kafka, messages on a topic: the only difference is where the lines come
from; see decisions/ADR-007-swapping-the-folder-for-a-queue.md.)

    docker compose exec spark spark-submit /opt/kloudkart/jobs/stream_events.py

A Structured Streaming query over the landing folder. Each micro-batch is written
by write_batch() in ONE transaction: raw events (duplicates ignored), quarantined
rows, the scoreboard minutes the batch touched, and the batch ledger row.
Design: decisions/ADR-001-postgres-write-path.md

Connection details come from the PG* environment variables only.
"""
from __future__ import annotations

import os
import sys
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import partial
from pathlib import Path

import psycopg
from pyspark.sql import DataFrame, SparkSession, functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent))
import shopper_parse as sp  # noqa: E402

@dataclass(frozen=True)
class Settings:
    """Everything the job reads from the environment, read once in main()."""
    landing: str
    checkpoint: str
    sql_dir: Path
    trigger: str
    max_files: int
    run_id: str
    source: str              # "folder" (default) or "kafka"
    kafka_bootstrap: str
    kafka_topic: str
    # Rehearsal only. fault_exit_at = before_commit|after_commit makes the job exit (status 137,
    # as a kill would) at that point of the first batch whose id is >= fault_at_batch.
    fault_exit_at: str
    fault_at_batch: int

    @property
    def heartbeat_file(self) -> Path:
        """Touched every few seconds while the process lives; the freshness alert reads its age."""
        return Path(self.checkpoint).parent / "job_heartbeat"

    @classmethod
    def from_environment(cls) -> "Settings":
        env = os.environ.get
        return cls(
            landing=env("LANDING_DIR", "/opt/kloudkart/landing"),
            checkpoint=env("CHECKPOINT_DIR", "/opt/kloudkart/checkpoints") + "/shopper_stream",
            sql_dir=Path(env("SQL_DIR", "/opt/kloudkart/sql")),
            trigger=env("TRIGGER_SECONDS", "5") + " seconds",
            max_files=int(env("MAX_FILES_PER_TRIGGER", "200")),
            run_id=env("RUN_ID") or uuid.uuid4().hex[:12],
            source=env("SOURCE", "folder"),
            kafka_bootstrap=env("KAFKA_BOOTSTRAP", "redpanda:9092"),
            kafka_topic=env("KAFKA_TOPIC", "shopper-events"),
            fault_exit_at=env("FAULT_EXIT_AT", ""),
            fault_at_batch=int(env("FAULT_AT_BATCH", "0")))


@dataclass
class Collected:
    """One micro-batch after parsing, as plain Python rows ready for PostgreSQL."""
    raw_rows: list[tuple]
    bad_rows: list[tuple]
    files: int
    rows_read: int
    oldest_landed: str | None

    @property
    def minutes(self) -> list[str]:
        return sorted({row[3] for row in self.raw_rows})   # column 3 is event_minute


INSERT_RAW = """
INSERT INTO raw_events (event_id, row_hash, event_time, event_minute, session_id,
    customer_id, product_id, category, event_type, quantity, unit_price_ghs,
    currency_original, device, city, source_file, landed_at)
VALUES (%s, %s, %s::timestamptz, %s::timestamptz, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
        %s::timestamptz)
ON CONFLICT (event_id, row_hash) DO NOTHING
"""
INSERT_QUARANTINE = """
INSERT INTO quarantine_events (line_hash, source_file, raw_line, reason, landed_at)
VALUES (%s, %s, %s, %s, %s::timestamptz)
ON CONFLICT (line_hash) DO NOTHING
"""
INSERT_BATCH = """
INSERT INTO ingest_batches (run_id, batch_id, files, rows_read, rows_inserted,
    rows_ignored, rows_quarantined, oldest_landed_at)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s::timestamptz)
"""


def log(settings: Settings, msg: str) -> None:
    print(f"{datetime.now(timezone.utc).isoformat(timespec='milliseconds')} run={settings.run_id} {msg}",
          flush=True)


def connect() -> psycopg.Connection:
    return psycopg.connect(
        host=os.environ["PGHOST"], port=os.environ["PGPORT"], dbname=os.environ["PGDATABASE"],
        user=os.environ["PGUSER"], password=os.environ["PGPASSWORD"])


def init_schema(settings: Settings) -> None:
    with connect() as conn:
        for name in ("001_schema.sql", "003_live_conversion.sql"):   # 002 is the per-batch refresh
            conn.execute((settings.sql_dir / name).read_text())
    log(settings, "schema ready")


def fault_point(settings: Settings, where: str, batch_id: int) -> None:
    if settings.fault_exit_at == where and batch_id >= settings.fault_at_batch:
        log(settings, f"FAULT INJECTED: exiting {where} batch={batch_id} (rehearsal)")
        os._exit(137)


def _ts(col: str) -> F.Column:
    return F.date_format(F.col(col), sp.ISO_FORMAT)


def collect(parsed: DataFrame) -> Collected:
    """Bring a parsed micro-batch to the driver: rows to keep, rows to quarantine, batch totals."""
    good = parsed.filter("reject_reason is null").dropDuplicates(["event_id", "row_hash"])
    raw_rows = [tuple(row) for row in good.select(
        "event_id", "row_hash", _ts("event_time"), _ts("event_minute"), "session_id",
        "customer_id", "product_id", "category", "event_type", "quantity",
        "unit_price_ghs", "currency_original", "device", "city", "source_file",
        _ts("landed_at")).collect()]
    bad_rows = [tuple(row) for row in parsed.filter("reject_reason is not null").select(
        "line_hash", "source_file", "line", "reject_reason", _ts("landed_at")).collect()]
    totals = parsed.agg(
        F.count("*").alias("n"),
        F.countDistinct("source_file").alias("files"),
        F.min(_ts("landed_at")).alias("oldest")).first()
    return Collected(raw_rows, bad_rows, totals["files"], totals["n"], totals["oldest"])


def store(settings: Settings, batch_id: int, batch: Collected) -> tuple[int, int]:
    """Write one batch in a single transaction; return (rows inserted, rows quarantined)."""
    with connect() as conn, conn.transaction():
        cur = conn.cursor()
        inserted = quarantined = 0
        if batch.raw_rows:
            cur.executemany(INSERT_RAW, batch.raw_rows, returning=False)
            inserted = cur.rowcount
        if batch.bad_rows:
            cur.executemany(INSERT_QUARANTINE, batch.bad_rows, returning=False)
            quarantined = cur.rowcount
        if batch.raw_rows:
            cur.execute((settings.sql_dir / "002_refresh_scoreboard.sql").read_text(),
                        {"minutes": batch.minutes})
        ignored = batch.rows_read - quarantined - inserted
        cur.execute(INSERT_BATCH, (settings.run_id, batch_id, batch.files, batch.rows_read, inserted,
                                   ignored, quarantined, batch.oldest_landed))
        fault_point(settings, "before_commit", batch_id)
    return inserted, quarantined


def write_batch(settings: Settings, batch_df: DataFrame, batch_id: int) -> None:
    started = time.monotonic()
    parsed = sp.parse(batch_df).persist()
    try:
        batch = collect(parsed)
        inserted, quarantined = store(settings, batch_id, batch)
        fault_point(settings, "after_commit", batch_id)
        log(settings, f"batch={batch_id} files={batch.files} read={batch.rows_read} inserted={inserted} "
                      f"ignored={batch.rows_read - quarantined - inserted} quarantined={quarantined} "
                      f"minutes={len(batch.minutes)} took={time.monotonic() - started:.2f}s committed")
    finally:
        parsed.unpersist()


HEARTBEAT_SECONDS = 5


def write_heartbeat(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"{time.time():.0f}\n", encoding="utf-8")


def keep_heartbeat(path: Path) -> None:
    """Runs on a daemon thread, so it stops with the process: a killed job stops beating."""
    while True:
        try:
            write_heartbeat(path)
        except OSError as error:               # the alert will say so; the job's work is unaffected
            print(f"heartbeat not written: {error}", file=sys.stderr, flush=True)
        time.sleep(HEARTBEAT_SECONDS)


def kafka_lines(spark: SparkSession, settings: Settings) -> DataFrame:
    """The same three columns read_lines() gives (line, source_file, landed_at), from a topic.
    One message is one CSV line; the batch_file header carries the file name the batch would
    have had; the message timestamp stands in for the landing time."""
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", settings.kafka_bootstrap)
           .option("subscribe", settings.kafka_topic)
           .option("startingOffsets", "earliest")          # only used when there is no checkpoint yet
           .option("includeHeaders", "true")
           .option("maxOffsetsPerTrigger", settings.max_files * 100)
           .load())
    return raw.select(
        F.col("value").cast("string").alias("line"),
        F.coalesce(F.expr("cast(filter(headers, h -> h.key = 'batch_file')[0].value as string)"),
                   F.concat(F.lit("topic:"), F.col("partition"), F.lit("/"), F.col("offset"))).alias("source_file"),
        F.col("timestamp").alias("landed_at"))


def main() -> None:
    settings = Settings.from_environment()
    threading.Thread(target=keep_heartbeat, args=(settings.heartbeat_file,), daemon=True).start()
    init_schema(settings)
    spark = (SparkSession.builder.appName("kloudkart-shopper-stream")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    if settings.source == "kafka":
        source = kafka_lines(spark, settings)
    else:
        # file name and landing time come from the source's _metadata column, which
        # is only visible here, before the stream reaches foreachBatch
        source = sp.read_lines(spark.readStream.format("text")
                               .option("maxFilesPerTrigger", settings.max_files)
                               .load(settings.landing))
    query = (source.writeStream
             .foreachBatch(partial(write_batch, settings))
             .option("checkpointLocation", settings.checkpoint)
             .trigger(processingTime=settings.trigger)
             .start())
    where = (f"topic={settings.kafka_topic}@{settings.kafka_bootstrap}" if settings.source == "kafka"
             else f"landing={settings.landing}")
    log(settings, f"stream started {where} checkpoint={settings.checkpoint} trigger={settings.trigger}")
    query.awaitTermination()


if __name__ == "__main__":
    main()
