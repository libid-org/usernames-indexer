-- The users across every chain, summed over the chains: each day's wallets
-- and new wallets, and every day together with no day. Which chain's row
-- counts a wallet follows which chain folded it first.
SELECT day, sum(wallets)::bigint, sum(new_wallets)::bigint
FROM names.stats_counts
WHERE measure = 'all_chains_users'
GROUP BY day
UNION ALL
SELECT NULL, sum(wallets)::bigint, 0
FROM names.stats_totals
WHERE measure = 'all_chains_users'
GROUP BY measure
ORDER BY 1
