-- The rollups of the days $2 on the chains $1: every key of the measures
-- $3, and the keys named by chain, measure and key ($4, $5, $6, pairwise).
-- One index search per chain, day and measure: a measure read under every
-- key takes the day's keys, a named one only its own by `key = ANY`. A
-- search per named key would grow with the listed tokens times the days.
-- Each named search is its own lateral, and OFFSET 0 keeps the planner from
-- flattening it into a join that scans every chain's rollups.
WITH named (chain_id, measure, keys) AS (
    SELECT chain_id, measure, array_agg(DISTINCT key)
    FROM unnest($4::bigint[], $5::text[], $6::bytea[]) AS n (chain_id, measure, key)
    GROUP BY chain_id, measure
)
SELECT c.chain_id, c.measure, c.key, c.day, c.count, c.amount::text AS amount,
       c.wallets, c.new_wallets
FROM unnest($1::bigint[]) AS ch (chain_id)
CROSS JOIN unnest($2::bigint[]) AS d (day)
JOIN names.stats_counts c
  ON c.chain_id = ch.chain_id AND c.measure = ANY($3::text[]) AND c.day = d.day
UNION ALL
SELECT n.chain_id, n.measure, c.key, d.day, c.count, c.amount::text,
       c.wallets, c.new_wallets
FROM named n
CROSS JOIN unnest($2::bigint[]) AS d (day)
CROSS JOIN LATERAL (
    SELECT c.key, c.count, c.amount, c.wallets, c.new_wallets
    FROM names.stats_counts c
    WHERE c.chain_id = n.chain_id AND c.measure = n.measure AND c.day = d.day
      AND c.key = ANY(n.keys)
    OFFSET 0) c
ORDER BY chain_id, day, measure, key
