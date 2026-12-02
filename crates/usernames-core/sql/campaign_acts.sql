-- The acts each entry's wallets made in [$3, $4) that name the wallet
-- alone, by entry, chain, kind and token: binds (`identity_bound`, counted
-- once per wallet and id node), refunds the wallet took (`refunded`, in the
-- listed tokens $5, $6 pairwise, with the amount released; the minimums
-- $7 are not read), the bind fees it paid (`bind_fee_paid`, in the chain's
-- coin) and the names it published (`handle_published`, once per wallet and
-- handle node). Rows with no chain count binds and published names across
-- chains, so one identity bound on several chains is one link.
--
-- Each wallet seeks its own history in the period.
WITH e AS MATERIALIZED (
    SELECT DISTINCT entry, wallet
    FROM unnest($1::int[], $2::bytea[]) AS e (entry, wallet)
), k AS MATERIALIZED (
    SELECT chain_id, token FROM unnest($5::bigint[], $6::bytea[]) AS k (chain_id, token)
)
SELECT e.entry, x.chain_id, x.kind, x.token,
       count(DISTINCT (e.wallet, x.id_node)) FILTER (WHERE x.kind = 'identity_bound')
           + count(DISTINCT (e.wallet, x.handle_node))
                 FILTER (WHERE x.kind = 'handle_published')
           + count(*) FILTER (WHERE x.kind NOT IN ('identity_bound', 'handle_published'))
           AS count,
       COALESCE(sum(CASE x.kind WHEN 'refunded' THEN x.released
                                WHEN 'bind_fee_paid' THEN x.amount END), 0)::text AS amount
FROM e
CROSS JOIN LATERAL (
    SELECT a.chain_id, a.block_number, a.log_index, a.roles
    FROM names.address_events a
    WHERE a.address = e.wallet
      AND a.block_time >= $3 AND a.block_time < $4) a
JOIN names.events x
  ON x.chain_id = a.chain_id AND x.block_number = a.block_number
 AND x.log_index = a.log_index
WHERE (x.kind IN ('identity_bound', 'handle_published') AND x.holder = e.wallet)
   OR (x.kind = 'refunded' AND x.sender = e.wallet
       AND (x.chain_id, x.token) IN (SELECT chain_id, token FROM k))
   OR (x.kind = 'bind_fee_paid' AND 'holder' = ANY (a.roles))
GROUP BY GROUPING SETS ((e.entry, x.chain_id, x.kind, x.token), (e.entry, x.kind))
HAVING GROUPING(x.chain_id) = 0 OR x.kind IN ('identity_bound', 'handle_published')
ORDER BY e.entry, x.chain_id NULLS FIRST, x.kind, x.token
