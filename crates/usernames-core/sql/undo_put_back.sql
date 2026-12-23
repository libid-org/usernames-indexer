-- The rows undo_delete.sql deleted, each as it stood at block $2: the oldest
-- image that a window of chain $1 above it recorded, and none for a row such
-- a window inserted first. One entry for each table with the trigger
-- `undo_recorded`.
WITH stood AS MATERIALIZED (
    SELECT DISTINCT ON (tbl, key) tbl, before
    FROM names.undo
    WHERE chain_id = $1 AND through > $2
    ORDER BY tbl, key, through, seq
), ids AS (
    INSERT INTO names.ids
    SELECT image.*
    FROM stood, jsonb_populate_record(NULL::names.ids, stood.before) AS image
    WHERE stood.tbl = 'names.ids'::regclass AND stood.before IS NOT NULL
), handles AS (
    INSERT INTO names.handles
    SELECT image.*
    FROM stood, jsonb_populate_record(NULL::names.handles, stood.before) AS image
    WHERE stood.tbl = 'names.handles'::regclass AND stood.before IS NOT NULL
), handle_nodes AS (
    INSERT INTO names.handle_nodes
    SELECT image.*
    FROM stood, jsonb_populate_record(NULL::names.handle_nodes, stood.before) AS image
    WHERE stood.tbl = 'names.handle_nodes'::regclass AND stood.before IS NOT NULL
), published AS (
    INSERT INTO names.published
    SELECT image.*
    FROM stood, jsonb_populate_record(NULL::names.published, stood.before) AS image
    WHERE stood.tbl = 'names.published'::regclass AND stood.before IS NOT NULL
), escrow_held AS (
    INSERT INTO names.escrow_held
    SELECT image.*
    FROM stood, jsonb_populate_record(NULL::names.escrow_held, stood.before) AS image
    WHERE stood.tbl = 'names.escrow_held'::regclass AND stood.before IS NOT NULL
), escrow_refundable AS (
    INSERT INTO names.escrow_refundable
    SELECT image.*
    FROM stood, jsonb_populate_record(NULL::names.escrow_refundable, stood.before) AS image
    WHERE stood.tbl = 'names.escrow_refundable'::regclass AND stood.before IS NOT NULL
), address_events AS (
    INSERT INTO names.address_events
    SELECT image.*
    FROM stood, jsonb_populate_record(NULL::names.address_events, stood.before) AS image
    WHERE stood.tbl = 'names.address_events'::regclass AND stood.before IS NOT NULL
), referrals AS (
    INSERT INTO names.referrals
    SELECT image.*
    FROM stood, jsonb_populate_record(NULL::names.referrals, stood.before) AS image
    WHERE stood.tbl = 'names.referrals'::regclass AND stood.before IS NOT NULL
), stats_counts AS (
    INSERT INTO names.stats_counts
    SELECT image.*
    FROM stood, jsonb_populate_record(NULL::names.stats_counts, stood.before) AS image
    WHERE stood.tbl = 'names.stats_counts'::regclass AND stood.before IS NOT NULL
), stats_totals AS (
    INSERT INTO names.stats_totals
    SELECT image.*
    FROM stood, jsonb_populate_record(NULL::names.stats_totals, stood.before) AS image
    WHERE stood.tbl = 'names.stats_totals'::regclass AND stood.before IS NOT NULL
), stats_wallet_days AS (
    INSERT INTO names.stats_wallet_days
    SELECT image.*
    FROM stood, jsonb_populate_record(NULL::names.stats_wallet_days, stood.before) AS image
    WHERE stood.tbl = 'names.stats_wallet_days'::regclass AND stood.before IS NOT NULL
)
INSERT INTO names.stats_firsts
SELECT image.*
FROM stood, jsonb_populate_record(NULL::names.stats_firsts, stood.before) AS image
WHERE stood.tbl = 'names.stats_firsts'::regclass AND stood.before IS NOT NULL
