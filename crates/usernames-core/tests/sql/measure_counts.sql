SELECT key, day, count, amount::TEXT, wallets, new_wallets
FROM names.stats_counts
WHERE chain_id = $1 AND measure = $2
ORDER BY key, day
