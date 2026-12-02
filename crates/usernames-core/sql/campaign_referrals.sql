-- The paid referrals each entry's wallets earned in [$3, $4), by entry and
-- chain: a `Referred` with outcome `paid` whose share the escrow forwarded
-- at the bind, credited to the wallet whose bind of the referrer node was
-- the last before it on that chain, with the share in the chain's coin. A
-- share the escrow held went to no holder at the bind, and counts for nobody.
--
-- Each wallet seeks the nodes it bound before $4 in its own history, then
-- each node's referrals in the period by `referrals_referrer_idx`, then the
-- node's last bind before each by `events_binds_idx`.
WITH e AS MATERIALIZED (
    SELECT DISTINCT entry, wallet
    FROM unnest($1::int[], $2::bytea[]) AS e (entry, wallet)
), nodes AS (
    SELECT DISTINCT e.entry, e.wallet, x.chain_id, x.handle_node
    FROM e
    CROSS JOIN LATERAL (
        SELECT a.chain_id, a.block_number, a.log_index
        FROM names.address_events a
        WHERE a.address = e.wallet AND a.block_time < $4
          AND 'holder' = ANY (a.roles)) a
    JOIN names.events x
      ON x.chain_id = a.chain_id AND x.block_number = a.block_number
     AND x.log_index = a.log_index
     AND x.kind = 'identity_bound' AND x.holder = e.wallet
)
SELECT n.entry, r.chain_id, count(*) AS count, sum(r.share)::text AS share
FROM nodes n
CROSS JOIN LATERAL (
    SELECT r.chain_id, r.block_number, r.log_index, r.share
    FROM names.referrals r
    WHERE r.referrer_node = n.handle_node
      AND r.block_time >= $3 AND r.block_time < $4
      AND r.chain_id = n.chain_id
      AND r.outcome = 'paid' AND r.delivery = 'forwarded') r
CROSS JOIN LATERAL (
    SELECT b.holder
    FROM names.events b
    WHERE b.handle_node = n.handle_node AND b.chain_id = r.chain_id
      AND b.kind = 'identity_bound'
      AND (b.block_number, b.log_index) < (r.block_number, r.log_index)
    ORDER BY b.block_number DESC, b.log_index DESC
    LIMIT 1) h
WHERE h.holder = n.wallet
GROUP BY n.entry, r.chain_id
ORDER BY n.entry, r.chain_id
