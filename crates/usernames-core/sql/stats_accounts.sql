-- The accounts bound per platform: distinct id nodes over every chain, so
-- one account bound on two chains, or renamed, is one. It reads names.ids
-- whole, one row per chain and id node ever bound, once per stats period.
SELECT platform_id, count(DISTINCT id_node) AS accounts
FROM names.ids
GROUP BY platform_id
ORDER BY platform_id
