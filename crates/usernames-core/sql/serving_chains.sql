-- Appended to a lookup across every chain: leaves out each chain a deep reorg
-- stopped for a replay (a cleared version beside a recorded error, as
-- `ChainState::stopped_for_replay` reads it), whose rows still hold the fork
-- the chain replaced until the next start clears them.
 AND {column} NOT IN (SELECT chain_id FROM names.chains WHERE indexer_version IS NULL AND window_error IS NOT NULL)
