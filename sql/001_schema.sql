-- Kloud Kart live shopper activity: every table the streaming job writes.
-- Idempotent: safe to run more than once (IF NOT EXISTS throughout).
-- Design rationale: decisions/ADR-001-postgres-write-path.md

-- ---------------------------------------------------------------------------
-- raw_events: one row per distinct event as received, after normalising
-- spellings and units. Nothing is overwritten and nothing is silently dropped.
--
-- Primary key is (event_id, row_hash), not event_id alone. row_hash is a hash of
-- the normalised row content (computed by the job). An exact re-send has the
-- same hash and is ignored by INSERT ... ON CONFLICT DO NOTHING. An event_id
-- reused for a different event has a different hash, so both rows are kept and
-- the clash stays visible in v_event_id_collisions.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS raw_events (
    event_id              text         NOT NULL,
    row_hash              text         NOT NULL,
    event_time            timestamptz  NOT NULL,
    event_minute          timestamptz  NOT NULL,  -- event_time cut to the minute, set by the job
    session_id            text,
    customer_id           text,                   -- blank for anonymous browsing
    product_id            integer,
    category              text         NOT NULL
        CHECK (category IN ('Phones and Accessories', 'Appliances', 'Fashion', 'Groceries')),
    event_type            text         NOT NULL
        CHECK (event_type IN ('view', 'add_to_cart', 'purchase')),
    quantity              integer,                -- kept as received; see data_findings.md
    unit_price_ghs        numeric(14,2),          -- pesewa prices converted to cedis by the job
    currency_original     text,                   -- what the file said (GHS or GHp)
    device                text,
    city                  text,
    source_file           text         NOT NULL,
    landed_at             timestamptz  NOT NULL,  -- when the file reached the landing folder
    ingested_at           timestamptz  NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (event_id, row_hash)
);

-- The scoreboard refresh reads raw_events by minute and category.
CREATE INDEX IF NOT EXISTS raw_events_minute_category_idx
    ON raw_events (event_minute, category);

-- ---------------------------------------------------------------------------
-- quarantine_events: rows the job could not accept, kept whole with the reason.
-- Keyed on the line's content alone (line_hash), so the same bad line arriving
-- again in a re-uploaded file under a new name adds nothing. source_file records
-- the first file it was seen in.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS quarantine_events (
    line_hash       text         PRIMARY KEY,
    source_file     text         NOT NULL,
    raw_line        text         NOT NULL,
    reason          text         NOT NULL,
    landed_at       timestamptz  NOT NULL,
    quarantined_at  timestamptz  NOT NULL DEFAULT clock_timestamp()
);

-- ---------------------------------------------------------------------------
-- scoreboard: counts per category per minute. A derived table: each batch
-- recomputes the minutes it touched from raw_events and overwrites them, so a
-- repeated or late batch cannot add to a count twice (see sql/002).
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS scoreboard (
    category              text         NOT NULL,
    window_start          timestamptz  NOT NULL,   -- start of the one-minute window
    views                 bigint       NOT NULL,
    cart_adds             bigint       NOT NULL,
    purchases             bigint       NOT NULL,
    purchase_revenue_ghs  numeric(16,2) NOT NULL,
    refreshed_at          timestamptz  NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (category, window_start)
);

-- ---------------------------------------------------------------------------
-- ingest_batches: one row per committed micro-batch. This is the ledger the
-- reconciliation and the latency report read. batch_id restarts at 0 if a
-- checkpoint is deleted, so it is not unique on its own: run_id tells runs apart.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ingest_batches (
    run_id             text         NOT NULL,   -- set per job start
    batch_id           bigint       NOT NULL,
    files              integer      NOT NULL,
    rows_read          integer      NOT NULL,
    rows_inserted      integer      NOT NULL,
    rows_ignored       integer      NOT NULL,   -- exact re-sends dropped by the keys
    rows_quarantined   integer      NOT NULL,   -- newly quarantined lines; read = inserted + ignored + quarantined
    oldest_landed_at   timestamptz,
    committed_at       timestamptz  NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (run_id, batch_id)
);

-- ---------------------------------------------------------------------------
-- Views for reading and for the alert.
-- ---------------------------------------------------------------------------

-- Event ids that appear with more than one distinct content: not re-sends.
CREATE OR REPLACE VIEW v_event_id_collisions AS
SELECT event_id, count(*) AS versions, min(event_time) AS first_time, max(event_time) AS last_time
FROM raw_events
GROUP BY event_id
HAVING count(*) > 1;

-- Landed-to-queryable time per batch, in seconds.
CREATE OR REPLACE VIEW v_batch_latency AS
SELECT run_id, batch_id, committed_at,
       extract(epoch FROM committed_at - oldest_landed_at) AS landed_to_queryable_s
FROM ingest_batches
WHERE oldest_landed_at IS NOT NULL;
