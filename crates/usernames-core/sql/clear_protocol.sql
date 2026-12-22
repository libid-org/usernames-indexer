-- A chain's protocol values withdrawn: a change was indexed and no read has
-- answered since, so the last read no longer says what the contracts hold.
UPDATE names.chains
SET protocol_block = NULL, operation_domain = NULL, node_keyed = NULL, proof_verifier = NULL,
    bind_fee = NULL, share_bps = NULL, source_fee_recipient = NULL, platforms = NULL,
    referral_splitter = NULL
WHERE chain_id = $1
