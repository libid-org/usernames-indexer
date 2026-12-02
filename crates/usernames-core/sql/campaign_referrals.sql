-- The paid referrals each entry's wallets earned in [$3, $4), by entry and
-- chain, with the share in the chain's coin:
-- - a share the escrow forwarded at the bind, credited to the wallet whose
--   bind of the referrer node was the last before the `Referred` on that
--   chain, at the `Referred`;
-- - a share the escrow held, credited to the wallet that claimed the round
--   holding it, at the claim, as a claimed deposit is dated.
--
-- Forwarded: each wallet seeks the nodes it bound before $4 in its own
-- history, then each node's referrals in the period by
-- `referrals_referrer_idx`, then the node's last bind before each by
-- `events_binds_idx`. Held: each wallet seeks its claims in the period in its
-- own history, then the round's first deposit by `events_first_deposit_idx`,
-- then the node's referrals between that deposit and the claim by
-- `referrals_referrer_idx`.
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
), forwarded AS (
    SELECT n.entry, r.chain_id, r.share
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
), claims AS MATERIALIZED (
    SELECT e.entry, x.chain_id, x.handle_node, x.token, x.round, x.block_time
    FROM e
    CROSS JOIN LATERAL (
        SELECT a.chain_id, a.block_number, a.log_index
        FROM names.address_events a
        WHERE a.address = e.wallet
          AND a.block_time >= $3 AND a.block_time < $4
          AND 'claimer' = ANY (a.roles)) a
    JOIN names.events x
      ON x.chain_id = a.chain_id AND x.block_number = a.block_number
     AND x.log_index = a.log_index
     AND x.kind = 'claimed' AND x.claimer = e.wallet
), held AS (
    -- A held share is deposited into the round it waits in, so it follows
    -- the round's first deposit; the claim settles every one of them. The
    -- round names it, not `delivery`, which the claim rewrites in place.
    SELECT c.entry, c.chain_id, r.share
    FROM claims c
    CROSS JOIN LATERAL (
        SELECT f.block_time
        FROM names.events f
        WHERE f.handle_node = c.handle_node AND f.chain_id = c.chain_id
          AND f.token = c.token AND f.round = c.round AND f.kind = 'deposited'
        ORDER BY f.block_number, f.log_index
        LIMIT 1) f
    CROSS JOIN LATERAL (
        SELECT r.share
        FROM names.referrals r
        WHERE r.referrer_node = c.handle_node
          AND r.block_time >= f.block_time AND r.block_time <= c.block_time
          AND r.chain_id = c.chain_id AND r.token = c.token AND r.round = c.round
          AND r.outcome = 'paid') r
)
SELECT p.entry, p.chain_id, count(*) AS count, sum(p.share)::text AS share
FROM (
    SELECT entry, chain_id, share FROM forwarded
    UNION ALL
    SELECT entry, chain_id, share FROM held
) p
GROUP BY p.entry, p.chain_id
ORDER BY p.entry, p.chain_id
