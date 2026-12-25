-- Every row of a derived table that a window of chain $1 above block $2
-- wrote, deleted by its key: undo_put_back.sql then inserts the rows as they
-- stood at $2. One entry for each table with the trigger `undo_recorded`.
WITH written AS MATERIALIZED (
    SELECT DISTINCT tbl, key FROM names.undo WHERE chain_id = $1 AND through > $2
), ids AS (
    DELETE FROM names.ids AS t
    USING written, jsonb_populate_record(NULL::names.ids, written.key) AS k
    WHERE written.tbl = 'names.ids'::regclass
      AND t.chain_id = k.chain_id AND t.id_node = k.id_node
), handles AS (
    DELETE FROM names.handles AS t
    USING written, jsonb_populate_record(NULL::names.handles, written.key) AS k
    WHERE written.tbl = 'names.handles'::regclass
      AND t.chain_id = k.chain_id AND t.handle_node = k.handle_node
), handle_nodes AS (
    DELETE FROM names.handle_nodes AS t
    USING written, jsonb_populate_record(NULL::names.handle_nodes, written.key) AS k
    WHERE written.tbl = 'names.handle_nodes'::regclass
      AND t.chain_id = k.chain_id AND t.handle_node = k.handle_node
), published AS (
    DELETE FROM names.published AS t
    USING written, jsonb_populate_record(NULL::names.published, written.key) AS k
    WHERE written.tbl = 'names.published'::regclass
      AND t.chain_id = k.chain_id AND t.owner = k.owner
), escrow_held AS (
    DELETE FROM names.escrow_held AS t
    USING written, jsonb_populate_record(NULL::names.escrow_held, written.key) AS k
    WHERE written.tbl = 'names.escrow_held'::regclass
      AND t.chain_id = k.chain_id AND t.handle_node = k.handle_node
      AND t.token = k.token
), escrow_refundable AS (
    DELETE FROM names.escrow_refundable AS t
    USING written, jsonb_populate_record(NULL::names.escrow_refundable, written.key) AS k
    WHERE written.tbl = 'names.escrow_refundable'::regclass
      AND t.sender = k.sender AND t.chain_id = k.chain_id
      AND t.handle_node = k.handle_node AND t.token = k.token
), address_events AS (
    DELETE FROM names.address_events AS t
    USING written, jsonb_populate_record(NULL::names.address_events, written.key) AS k
    WHERE written.tbl = 'names.address_events'::regclass
      AND t.chain_id = k.chain_id AND t.address = k.address
      AND t.block_time = k.block_time AND t.block_number = k.block_number
      AND t.log_index = k.log_index
), referrals AS (
    DELETE FROM names.referrals AS t
    USING written, jsonb_populate_record(NULL::names.referrals, written.key) AS k
    WHERE written.tbl = 'names.referrals'::regclass
      AND t.chain_id = k.chain_id AND t.block_number = k.block_number
      AND t.log_index = k.log_index
), stats_counts AS (
    DELETE FROM names.stats_counts AS t
    USING written, jsonb_populate_record(NULL::names.stats_counts, written.key) AS k
    WHERE written.tbl = 'names.stats_counts'::regclass
      AND t.chain_id = k.chain_id AND t.measure = k.measure AND t.day = k.day
      AND t.key = k.key
), stats_totals AS (
    DELETE FROM names.stats_totals AS t
    USING written, jsonb_populate_record(NULL::names.stats_totals, written.key) AS k
    WHERE written.tbl = 'names.stats_totals'::regclass
      AND t.chain_id = k.chain_id AND t.measure = k.measure AND t.key = k.key
), stats_wallet_days AS (
    DELETE FROM names.stats_wallet_days AS t
    USING written, jsonb_populate_record(NULL::names.stats_wallet_days, written.key) AS k
    WHERE written.tbl = 'names.stats_wallet_days'::regclass
      AND t.chain_id = k.chain_id AND t.measure = k.measure AND t.key = k.key
      AND t.wallet = k.wallet AND t.day = k.day
)
DELETE FROM names.stats_firsts AS t
USING written, jsonb_populate_record(NULL::names.stats_firsts, written.key) AS k
WHERE written.tbl = 'names.stats_firsts'::regclass
  AND t.chain_id = k.chain_id AND t.measure = k.measure AND t.key = k.key
  AND t.wallet = k.wallet
