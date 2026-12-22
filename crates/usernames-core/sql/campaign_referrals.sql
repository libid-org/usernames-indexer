-- How many paid referrals each entry's wallets earned in [$3, $4), and the
-- distinct id nodes their binds bound, one row per entry and platform of the
-- bound handle:
-- - a share the escrow forwarded at the bind, credited to the wallet whose
--   bind of the referrer node was the last before the `Referred` on that
--   chain, at the `Referred`;
-- - a share the escrow held, credited to the wallet that claimed the round
--   holding it, at the claim, as a claimed deposit is dated.
-- A bind by a wallet of the same entry is the person inviting itself and
-- counts nowhere: each wallet carries its entry's wallets, the few its
-- identifiers reach, and a referral whose binder is among them drops, so the
-- check costs those few per referral, never the whole batch.
--
-- Forwarded: each wallet seeks the nodes it bound before $4 in its own
-- history, then each node's referrals in the period by
-- `referrals_referrer_idx`, then the node's last bind before each by
-- `events_binds_idx`. Held: each wallet seeks its claims in the period in its
-- own history, then the round's first deposit by `events_first_deposit_idx`,
-- then the node's referrals between that deposit and the claim by
-- `referrals_referrer_idx`. A referral finds its bind's id node in its own
-- transaction: its `referred` row by `events_pkey`, then the
-- last bind of its handle before it by `events_binds_idx`, as a bind logs
-- `IdentityBound` first; a share claimed later keeps that bind's node.
WITH e AS MATERIALIZED (
    SELECT entry, wallet, array_agg(wallet) OVER (PARTITION BY entry) AS wallets
    FROM (SELECT DISTINCT entry, wallet
          FROM unnest($1::int[], $2::bytea[]) AS e (entry, wallet)) e
), nodes AS (
    SELECT DISTINCT e.entry, e.wallet, e.wallets, x.chain_id, x.handle_node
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
    SELECT n.entry, r.chain_id, r.block_number, r.log_index, r.handle_node,
           r.platform_id
    FROM nodes n
    CROSS JOIN LATERAL (
        SELECT r.chain_id, r.block_number, r.log_index, r.handle_node,
               r.platform_id, r.binder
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
      AND r.binder <> ALL (n.wallets)
), claims AS MATERIALIZED (
    SELECT e.entry, e.wallets, x.chain_id, x.handle_node, x.token, x.round, x.block_time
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
    SELECT c.entry, r.chain_id, r.block_number, r.log_index, r.handle_node,
           r.platform_id
    FROM claims c
    CROSS JOIN LATERAL (
        SELECT f.block_time
        FROM names.events f
        WHERE f.handle_node = c.handle_node AND f.chain_id = c.chain_id
          AND f.token = c.token AND f.round = c.round AND f.kind = 'deposited'
        ORDER BY f.block_number, f.log_index
        LIMIT 1) f
    CROSS JOIN LATERAL (
        SELECT r.chain_id, r.block_number, r.log_index, r.handle_node,
               r.platform_id, r.binder
        FROM names.referrals r
        WHERE r.referrer_node = c.handle_node
          AND r.block_time >= f.block_time AND r.block_time <= c.block_time
          AND r.chain_id = c.chain_id AND r.token = c.token AND r.round = c.round
          AND r.outcome = 'paid') r
    WHERE r.binder <> ALL (c.wallets)
), paid AS (
    SELECT * FROM forwarded
    UNION ALL
    SELECT * FROM held
)
SELECT p.entry, p.platform_id, count(*) AS referrals,
       count(DISTINCT b.id_node) AS accounts
FROM paid p
LEFT JOIN LATERAL (
    SELECT b.id_node
    FROM names.events x
    JOIN names.events b
      ON b.handle_node = p.handle_node AND b.chain_id = p.chain_id
     AND b.block_number = p.block_number AND b.kind = 'identity_bound'
     AND b.tx_hash = x.tx_hash
    WHERE x.chain_id = p.chain_id AND x.block_number = p.block_number
      AND x.log_index = p.log_index
      AND b.log_index < p.log_index
    ORDER BY b.log_index DESC
    LIMIT 1) b ON true
GROUP BY p.entry, p.platform_id
ORDER BY p.entry, p.platform_id
