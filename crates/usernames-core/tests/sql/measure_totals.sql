SELECT key, count, amount::TEXT, wallets
FROM names.stats_totals
WHERE chain_id = $1 AND measure = $2
ORDER BY key
