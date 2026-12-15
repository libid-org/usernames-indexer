-- Chain $1's journal is folded again from its first row, under fold rule $2.
UPDATE names.chains
SET stats_rule = $2, stats_folded = false, stats_block = -1, stats_log_index = -1
WHERE chain_id = $1
