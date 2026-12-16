-- One user more in chain $1's rollups than its journal folds: a marker a
-- fold of the journal would remove.
UPDATE names.stats_totals SET wallets = wallets + 1
WHERE chain_id = $1 AND measure = 'users' AND key = '\x'::bytea
