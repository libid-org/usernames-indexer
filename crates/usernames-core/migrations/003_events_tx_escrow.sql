-- /v1/tx/{chain}/{hash}: the escrow payments one transaction logged, newest
-- first. A page seeks the chain and the hash, then reads in the history's
-- order, however many deposits one transaction makes.
CREATE INDEX events_tx_escrow_idx
    ON names.events (chain_id, tx_hash, block_time, block_number, log_index)
    WHERE kind IN ('deposited', 'forwarded');
