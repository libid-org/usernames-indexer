-- A chain's protocol values as read at one block, under the window's hold on
-- the row.
UPDATE names.chains
SET protocol_block = $2, operation_domain = $3, node_keyed = $4, proof_verifier = $5,
    bind_fee = $6::numeric, share_bps = $7, platforms = $8
WHERE chain_id = $1
