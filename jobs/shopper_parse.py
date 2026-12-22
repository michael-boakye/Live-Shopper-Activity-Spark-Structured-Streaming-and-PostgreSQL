"""Parsing and cleaning of raw feed lines, in Spark SQL only (no Python UDFs).

Input: a DataFrame of raw text lines with columns line, source_file, landed_at.
Output: one row per non-header, non-blank line with the cleaned fields, a
row_hash, and reject_reason (null when the row is accepted).

Assumptions, each recorded in data_findings.md:
  - timestamps with no offset are UTC (the machine and the +00:00 rows agree);
  - epoch timestamps with 13 digits are milliseconds, otherwise seconds;
  - currency 'GHp' means pesewas: the price is divided by 100;
  - 'checkout' counts as a purchase, as the generator's spellings list it;
  - an event more than LATE_LIMIT_HOURS older than its file's landing is "too_late" and
    is set aside with the reason, not stored (ADR-006).
"""
from __future__ import annotations

import os

from pyspark.sql import DataFrame, functions as F

# The feed has 12 columns, read here as c0..c12 by position (c12 catches an unlisted extra column):
#   c0 event_id  c1 event_time  c2 session_id  c3 customer_id  c4 product_id  c5 category
#   c6 event_type  c7 quantity  c8 unit_price  c9 currency  c10 device  c11 city
N_FIELDS = 12
# Spark datetime patterns (the literals are split only so no tool mistakes them for template text)
DATE_TIME_FORMAT = "yyyy-MM" "-dd HH:mm:ss"
ISO_FORMAT = "yyyy-MM" "-dd'T'HH:mm:ss.SSSXXX"
LATE_LIMIT_HOURS = int(os.environ.get("LATE_LIMIT_HOURS", "48"))   # ADR-006
NULL_SENTINEL = "\u0001"          # never in the data: keeps an empty field "" and a missing one null
CSV_OPTIONS = {"nullValue": NULL_SENTINEL, "mode": "PERMISSIVE", "quote": '"'}
FIELD_SCHEMA = ", ".join(f"c{i} string" for i in range(N_FIELDS + 1))

# normalised spelling (lower case, no spaces or underscores) -> canonical value
EVENT_TYPES = {
    "view": "view", "pageview": "view", "productview": "view",
    "addtocart": "add_to_cart", "cartadd": "add_to_cart",
    "purchase": "purchase", "checkout": "purchase",
}
CATEGORIES = {
    "phonesandaccessories": "Phones and Accessories",
    "phones&accessories": "Phones and Accessories",
    "appliances": "Appliances",
    "fashion": "Fashion",
    "groceries": "Groceries",
}


def _lookup(column: F.Column, mapping: dict) -> F.Column:
    """Map a free-text column through a dict, ignoring case, spaces and underscores."""
    pairs = [value for spelling, canonical in mapping.items() for value in (F.lit(spelling), F.lit(canonical))]
    key = F.regexp_replace(F.lower(F.trim(column)), r"[\s_]", "")
    return F.create_map(*pairs)[key]


def _split_fields(lines: DataFrame) -> DataFrame:
    """Split each line into c0..c12, drop blank lines and the header line."""
    split = F.from_csv(F.col("line"), FIELD_SCHEMA, CSV_OPTIONS)
    positional = [F.col(f"split.c{index}").alias(f"c{index}") for index in range(N_FIELDS + 1)]
    fields = lines.select("line", "source_file", "landed_at", split.alias("split")).select(
        "line", "source_file", "landed_at", *positional)
    return fields.filter(F.trim(F.col("line")) != "").filter(F.lower(F.trim(F.col("c0"))) != "event_id")


def _event_time() -> F.Column:
    """The event time from column c1, in any of the four formats the feed uses; null if it is none of them."""
    raw_time = F.trim(F.col("c1"))
    looks_like_epoch = raw_time.rlike(r"^\d{9,13}(\.\d+)?$")
    epoch_seconds = F.when(F.length(F.split(raw_time, r"\.").getItem(0)) == 13,
                           F.expr("try_cast(c1 as double)") / 1000).otherwise(F.expr("try_cast(c1 as double)"))
    return F.coalesce(
        F.when(looks_like_epoch, epoch_seconds.cast("timestamp")),
        F.expr(f"try_to_timestamp(c1, '{DATE_TIME_FORMAT}')"),
        F.expr("try_to_timestamp(c1, 'dd/MM/yyyy HH:mm')"),
        F.expr("try_to_timestamp(c1)"),            # ISO 8601, with or without offset
    )


def _price_ghs(currency: F.Column) -> F.Column:
    """The unit price in cedis from column c8: text is cleaned, and pesewas (GHp) are divided by 100."""
    price = F.expr("try_cast(nullif(regexp_replace(trim(c8), '[^0-9.\\\\-]', ''), '') as decimal(16,2))")
    return F.when(currency == "GHp", (price / 100).cast("decimal(14,2)")).otherwise(price.cast("decimal(14,2)"))


def _clean_columns(fields: DataFrame) -> DataFrame:
    """The cleaned, named columns the tables need, from the raw c0..c12."""
    currency = F.trim(F.col("c9"))
    return fields.select(
        "line", "source_file", "landed_at", "c11",
        F.trim(F.col("c0")).alias("event_id"),
        _event_time().alias("event_time"),
        F.nullif(F.trim(F.col("c2")), F.lit("")).alias("session_id"),
        F.nullif(F.trim(F.col("c3")), F.lit("")).alias("customer_id"),
        F.expr("try_cast(c4 as int)").alias("product_id"),
        _lookup(F.col("c5"), CATEGORIES).alias("category"),
        _lookup(F.col("c6"), EVENT_TYPES).alias("event_type"),
        F.expr("try_cast(c7 as int)").alias("quantity"),
        _price_ghs(currency).alias("unit_price_ghs"),
        currency.alias("currency_original"),
        F.nullif(F.lower(F.trim(F.col("c10"))), F.lit("")).alias("device"),
        F.nullif(F.trim(F.split(F.col("c11"), ",").getItem(0)), F.lit("")).alias("city"),
    ).withColumn("event_minute", F.date_trunc("minute", F.col("event_time")))


def _reject_reason() -> F.Column:
    """The reasons a row cannot be stored, joined by '; ', or null when it can. A short row gets only that reason."""
    is_purchase = F.col("event_type") == "purchase"
    is_short = F.col("c11").isNull()
    too_old = F.col("event_time") < F.col("landed_at") - F.expr(f"interval {LATE_LIMIT_HOURS} hours")
    reasons = F.concat_ws(
        "; ",
        F.when(is_short, F.lit("short_row")),
        F.when(~is_short & (F.col("event_id") == ""), F.lit("missing_event_id")),
        F.when(~is_short & F.col("event_time").isNull(), F.lit("bad_event_time")),
        F.when(~is_short & F.col("event_time").isNotNull() & too_old, F.lit("too_late")),
        F.when(~is_short & F.col("event_type").isNull(), F.lit("unknown_event_type")),
        F.when(~is_short & F.col("category").isNull(), F.lit("unknown_category")),
        F.when(~is_short & is_purchase & (F.col("quantity").isNull() | (F.col("quantity") <= 0)),
               F.lit("purchase_bad_quantity")),
        F.when(~is_short & is_purchase & (F.col("unit_price_ghs").isNull() | (F.col("unit_price_ghs") <= 0)),
               F.lit("purchase_bad_price")),
        F.when(~is_short & is_purchase & ~F.col("currency_original").isin("GHS", "GHp"),
               F.lit("purchase_bad_currency")),
    )
    return F.when(reasons != "", reasons)


def _row_hash() -> F.Column:
    """A SHA-256 of the cleaned content, so a spelling or format difference does not make a new event."""
    time_text = F.date_format(F.col("event_time"), ISO_FORMAT)
    content = [F.col("event_id"), time_text, F.col("session_id"), F.col("customer_id"),
               F.col("product_id").cast("string"), F.col("category"), F.col("event_type"),
               F.col("quantity").cast("string"), F.col("unit_price_ghs").cast("string"),
               F.col("device"), F.col("city")]
    return F.sha2(F.concat_ws("\u001f", *content), 256)


def parse(lines: DataFrame) -> DataFrame:
    """Raw lines in; one cleaned row per data line out, with row_hash, line_hash and reject_reason."""
    cleaned = _clean_columns(_split_fields(lines))
    return (cleaned.withColumn("reject_reason", _reject_reason())
            .withColumn("row_hash", _row_hash())
            .withColumn("line_hash", F.sha2(F.col("line"), 256))
            .drop("c11"))


def read_lines(text_source: DataFrame) -> DataFrame:
    """Shape a text-source DataFrame (static or streaming) for parse()."""
    return text_source.select(
        F.col("value").alias("line"),
        F.regexp_extract(F.col("_metadata.file_path"), r"[^/]+$", 0).alias("source_file"),
        F.col("_metadata.file_modification_time").alias("landed_at"),
    )
