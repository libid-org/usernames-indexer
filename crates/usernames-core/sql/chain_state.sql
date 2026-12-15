-- One chain's row, with how long its last report stays good by the
-- database's clock, the one that stamped it.
SELECT chain_id, indexer_version, contract, escrow, referral_splitter, deploy_block, cursor, head,
       target, final_block, reported_at,
       valid_until - EXTRACT(EPOCH FROM now())::bigint AS valid_for,
       window_error, proof_verifier, bind_fee::text AS bind_fee,
       protocol_block, operation_domain, node_keyed, share_bps, source_fee_recipient, platforms
FROM names.chains
WHERE chain_id = $1
