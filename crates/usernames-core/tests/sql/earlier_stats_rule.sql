-- Chain $1's rollups under an earlier fold rule: its next start folds again.
UPDATE names.chains SET stats_rule = 0 WHERE chain_id = $1
