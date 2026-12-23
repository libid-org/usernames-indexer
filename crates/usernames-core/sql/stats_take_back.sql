-- Chain $1's rollups, but its share of the users across every chain, which
-- stats_across_correct.sql corrects for the wallets answered here: those
-- the chain held under `users`.
WITH counts AS (
         DELETE FROM names.stats_counts
         WHERE chain_id = $1 AND measure <> 'all_chains_users'),
     totals AS (
         DELETE FROM names.stats_totals
         WHERE chain_id = $1 AND measure <> 'all_chains_users'),
     wallet_days AS (
         DELETE FROM names.stats_wallet_days WHERE chain_id = $1),
     firsts AS (
         DELETE FROM names.stats_firsts WHERE chain_id = $1
         RETURNING measure, wallet)
SELECT wallet FROM firsts WHERE measure = 'users'
