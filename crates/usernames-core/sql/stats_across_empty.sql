-- The users across every chain on the days $1, and over every day: where
-- the chains' shares add up to no wallet, no chain keeps a row, as if none
-- had counted one. After stats_across_correct.sql, under the same lock.
WITH counts AS (
    DELETE FROM names.stats_counts
    WHERE measure = 'all_chains_users' AND day IN (
        SELECT day
        FROM names.stats_counts
        WHERE measure = 'all_chains_users' AND day = ANY ($1::bigint[])
        GROUP BY day
        HAVING sum(wallets) = 0)
)
DELETE FROM names.stats_totals
WHERE measure = 'all_chains_users'
  AND 0 = (SELECT sum(wallets) FROM names.stats_totals
           WHERE measure = 'all_chains_users')
