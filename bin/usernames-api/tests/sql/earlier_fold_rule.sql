-- Chain $1's rollups as an earlier fold rule left them: one user more than
-- this build folds, under rule 0.
WITH users AS (
    UPDATE names.stats_totals SET wallets = wallets + 1
    WHERE chain_id = $1 AND measure = 'users' AND key = '\x'::bytea)
UPDATE names.chains SET stats_rule = 0 WHERE chain_id = $1
