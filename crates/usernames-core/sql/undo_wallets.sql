-- The wallets whose rows under `users` the windows of chain $1 above block $2
-- wrote, for stats_across_correct.sql.
SELECT DISTINCT (key ->> 'wallet')::bytea
FROM names.undo
WHERE chain_id = $1 AND through > $2
  AND tbl IN ('names.stats_wallet_days'::regclass, 'names.stats_firsts'::regclass)
  AND key ->> 'measure' = 'users'
