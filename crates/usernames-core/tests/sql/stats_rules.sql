-- Each chain, the fold rule its stats rollups hold its journal by, and
-- whether its writer is the one that last checked it.
SELECT chain_id, stats_rule, coalesce(stats_writer = writer, false)
FROM names.chains
ORDER BY chain_id
