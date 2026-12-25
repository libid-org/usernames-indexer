-- Chain $1's total of its users, locked: what folds or takes back the
-- chain's rollups waits here, its rows in the other rollups written.
SELECT true FROM names.stats_totals
WHERE chain_id = $1 AND measure = 'users' AND key = ''
FOR UPDATE
