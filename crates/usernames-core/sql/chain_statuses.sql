-- Every chain's row and the names it goes by: what /v1/status lists.
SELECT c.chain_id, c.indexer_version, c.contract, c.escrow, c.referral_splitter, c.deploy_block,
       c.cursor, c.head, c.target, c.final_block, c.reported_at,
       c.valid_until - EXTRACT(EPOCH FROM now())::bigint AS valid_for,
       c.window_error, c.proof_verifier, c.bind_fee::text AS bind_fee,
       c.protocol_block, c.operation_domain, c.node_keyed, c.share_bps,
       c.source_fee_recipient, c.platforms,
       COALESCE(n.names, '{}') AS names
FROM names.chains c
LEFT JOIN LATERAL (
    SELECT array_agg(name ORDER BY name) AS names
    FROM names.chain_names
    WHERE chain_id = c.chain_id
) n ON true
ORDER BY c.chain_id
