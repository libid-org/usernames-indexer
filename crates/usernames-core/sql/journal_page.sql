-- The next $4 rows of chain $1's journal after position ($2, $3), in chain
-- order, as a rollback rebuilds the projections from them.
SELECT block_number, log_index, tx_hash, block_time, kind, handle_node,
       platform_id, holder, id_node, observed_at, ceremony_version, verifier,
       authorization_digest, client_identifier, receiver, token, sender, claimer,
       recipient, round::text AS round, amount::text AS amount, released::text AS released,
       received::text AS received,
       refundable_at, referrer_node, referrer_platform, share::text AS share, outcome,
       source_platform, source_id, source_fee::text AS source_fee,
       paid::text AS paid
FROM names.events
WHERE chain_id = $1 AND (block_number, log_index) > ($2, $3)
ORDER BY block_number, log_index
LIMIT $4
