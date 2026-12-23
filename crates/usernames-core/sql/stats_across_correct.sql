-- The users across every chain, for the wallets $2 whose rows under `users`
-- chain $1 took back: a wallet's days and first day under chain 0 are those
-- some chain still holds under `users`, which names the same wallets and
-- days (stats_fold_facts.sql). What goes comes off chain $1's own share,
-- whichever chain counted it, so a share may be negative: only their sum is
-- read. Answers the days it took a wallet off, for stats_across_empty.sql.
-- Runs under stats_clear_lock.sql, taken by a statement before it: one that
-- waits inside this statement would read the rows from before the wait.
WITH touched AS MATERIALIZED (
    SELECT DISTINCT wallet FROM unnest($2::bytea[]) AS t (wallet)
), gone AS (
    DELETE FROM names.stats_wallet_days AS shared
    USING touched
    WHERE shared.chain_id = 0 AND shared.measure = 'all_chains_users'
      AND shared.key = '' AND shared.wallet = touched.wallet
      AND NOT EXISTS (
          SELECT 1
          FROM names.chains c
          JOIN names.stats_wallet_days own
            ON own.chain_id = c.chain_id AND own.measure = 'users'
               AND own.key = '' AND own.wallet = shared.wallet
               AND own.day = shared.day)
    RETURNING shared.day
), firsts AS MATERIALIZED (
    SELECT shared.wallet, shared.day AS was, (
               SELECT min(own.day)
               FROM names.chains c
               JOIN names.stats_firsts own
                 ON own.chain_id = c.chain_id AND own.measure = 'users'
                    AND own.key = '' AND own.wallet = shared.wallet) AS day
    FROM touched
    JOIN names.stats_firsts shared
      ON shared.chain_id = 0 AND shared.measure = 'all_chains_users'
         AND shared.key = '' AND shared.wallet = touched.wallet
), forgotten AS (
    DELETE FROM names.stats_firsts AS shared
    USING firsts
    WHERE firsts.day IS NULL AND shared.chain_id = 0
      AND shared.measure = 'all_chains_users' AND shared.key = ''
      AND shared.wallet = firsts.wallet
), moved AS (
    UPDATE names.stats_firsts AS shared
    SET day = firsts.day
    FROM firsts
    WHERE firsts.day <> firsts.was AND shared.chain_id = 0
      AND shared.measure = 'all_chains_users' AND shared.key = ''
      AND shared.wallet = firsts.wallet
), deltas AS MATERIALIZED (
    SELECT day, sum(wallets) AS wallets, sum(new_wallets) AS new_wallets
    FROM (
        SELECT day, -1 AS wallets, 0 AS new_wallets FROM gone
        UNION ALL
        SELECT was, 0, -1 FROM firsts WHERE day IS DISTINCT FROM was
        UNION ALL
        SELECT day, 0, 1 FROM firsts WHERE day <> was
    ) d
    GROUP BY day
), counts AS (
    INSERT INTO names.stats_counts AS c
        (chain_id, measure, day, key, count, amount, wallets, new_wallets)
    SELECT $1, 'all_chains_users', day, '', 0, 0, wallets, new_wallets
    FROM deltas
    ON CONFLICT (chain_id, measure, day, key) DO UPDATE
    SET wallets = c.wallets + excluded.wallets,
        new_wallets = c.new_wallets + excluded.new_wallets
), totals AS (
    INSERT INTO names.stats_totals AS t
        (chain_id, measure, key, count, amount, wallets)
    SELECT $1, 'all_chains_users', '', 0, 0, sum(new_wallets)
    FROM deltas
    HAVING sum(new_wallets) <> 0
    ON CONFLICT (chain_id, measure, key) DO UPDATE
    SET wallets = t.wallets + excluded.wallets
)
SELECT day FROM deltas WHERE wallets < 0
