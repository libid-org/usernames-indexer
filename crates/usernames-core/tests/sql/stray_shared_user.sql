-- A wallet across every chain that no chain's journal names, counted by
-- chain $1 on day $2.
WITH days AS (
    INSERT INTO names.stats_wallet_days (chain_id, measure, key, wallet, day)
    VALUES (0, 'all_chains_users', '', '\xdead', $2)),
     firsts AS (
    INSERT INTO names.stats_firsts (chain_id, measure, key, wallet, day)
    VALUES (0, 'all_chains_users', '', '\xdead', $2)),
     totals AS (
    UPDATE names.stats_totals SET wallets = wallets + 1
    WHERE chain_id = $1 AND measure = 'all_chains_users')
UPDATE names.stats_counts
SET wallets = wallets + 1, new_wallets = new_wallets + 1
WHERE chain_id = $1 AND measure = 'all_chains_users' AND day = $2
