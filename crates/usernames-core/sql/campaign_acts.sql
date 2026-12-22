-- The binds and publishes each entry's wallets made in [$3, $4) as holder,
-- by entry and platform: links (`identity_bound`, once per wallet, id node
-- and chain), published names (`handle_published`, once per wallet, handle
-- node and chain), so one identity on 5 chains is 5 links, and the distinct
-- id nodes bound, so that identity is one account. An id node and a handle
-- node each belong to one platform, so an entry's links and names are the
-- sum of its platforms'.
--
-- Each wallet seeks its own history in the period.
WITH e AS MATERIALIZED (
    SELECT DISTINCT entry, wallet
    FROM unnest($1::int[], $2::bytea[]) AS e (entry, wallet)
)
SELECT e.entry, x.platform_id,
       count(DISTINCT (e.wallet, x.id_node, x.chain_id))
           FILTER (WHERE x.kind = 'identity_bound') AS links,
       count(DISTINCT (e.wallet, x.handle_node, x.chain_id))
           FILTER (WHERE x.kind = 'handle_published') AS published,
       count(DISTINCT x.id_node)
           FILTER (WHERE x.kind = 'identity_bound') AS accounts
FROM e
CROSS JOIN LATERAL (
    SELECT a.chain_id, a.block_number, a.log_index
    FROM names.address_events a
    WHERE a.address = e.wallet
      AND a.block_time >= $3 AND a.block_time < $4) a
JOIN names.events x
  ON x.chain_id = a.chain_id AND x.block_number = a.block_number
 AND x.log_index = a.log_index
WHERE x.kind IN ('identity_bound', 'handle_published') AND x.holder = e.wallet
GROUP BY e.entry, x.platform_id
ORDER BY e.entry, x.platform_id
