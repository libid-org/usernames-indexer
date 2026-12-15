-- Chain $1's bind at block $2 journaled again at block $3, as a re-proof by the
-- same holder there would be; returns what upsert_handle.sql binds.
INSERT INTO names.events (
    chain_id, block_number, log_index, tx_hash, block_time, kind, handle_node,
    platform_id, holder, id_node, observed_at, ceremony_version)
SELECT chain_id, $3, log_index, tx_hash, block_time + ($3 - $2), kind, handle_node,
       platform_id, holder, id_node, observed_at + 1, ceremony_version
FROM names.events
WHERE chain_id = $1 AND block_number = $2 AND kind = 'identity_bound'
RETURNING handle_node, platform_id, holder, id_node, observed_at, ceremony_version
