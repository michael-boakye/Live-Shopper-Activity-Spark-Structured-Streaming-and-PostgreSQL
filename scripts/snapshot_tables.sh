#!/bin/sh
# Print row counts and content fingerprints of the tables (read-only).
# Usage: sh scripts/snapshot_tables.sh [database]   (default: the production database)
# refreshed_at / ingested_at are excluded: they change on a rewrite, the data must not.
docker exec kloudkart_analytics sh -c 'psql -U "$POSTGRES_USER" -d "${1:-$POSTGRES_DB}" -At -F " " -c "
select \$\$raw_events\$\$, count(*), md5(string_agg(event_id || row_hash, \$\$,\$\$ order by event_id, row_hash)) from raw_events
union all select \$\$quarantine_events\$\$, count(*), md5(string_agg(line_hash, \$\$,\$\$ order by line_hash)) from quarantine_events
union all select \$\$scoreboard\$\$, count(*), md5(string_agg(category || window_start::text || views || cart_adds || purchases || purchase_revenue_ghs, \$\$,\$\$ order by category, window_start)) from scoreboard
union all select \$\$ingest_batches\$\$, count(*), \$\$-\$\$ from ingest_batches"' _ "$1"
