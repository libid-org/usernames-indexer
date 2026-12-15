-- A chain's protocol values as read at one block, under the window's hold on
-- the row, with the splitter the bind fee was read from: the newest started
-- by that block.
UPDATE names.chains
SET protocol_block = $2, operation_domain = $3, node_keyed = $4, proof_verifier = $5,
    bind_fee = $6::numeric, share_bps = $7, platforms = $8,
    referral_splitter = (SELECT s.address FROM names.splitters s
                         WHERE s.chain_id = $1 AND s.from_block <= $2
                         ORDER BY s.from_block DESC LIMIT 1)
WHERE chain_id = $1
