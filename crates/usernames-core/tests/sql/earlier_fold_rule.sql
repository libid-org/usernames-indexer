-- Chain $1's rollups marked as folded under rule 0, one before this build's.
UPDATE names.chains SET stats_rule = 0 WHERE chain_id = $1
