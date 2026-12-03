-- The wallets each identifier reached as of $4 (`to`), as (identifier,
-- wallet) rows, so a re-link after `to` moves no past period:
-- - a wallet, once it acted as holder, sender or claimer before $4 (a fee
--   receiver or a recipient is named by whoever sends);
-- - an id node, on each chain, the holder of its last bind before $4;
-- - a handle node, on each chain, the holder of its last bind before $4,
--   unless that bind's identity bound another handle before $4, which
--   retired this one.
-- $1 numbers the identifiers, $2 says what each key is, $3 holds the keys.
--
-- No index finds an identity's binds by its id node, so `walk` starts at its
-- latest bind, on the handle `ids` points at now, and steps back while the
-- bind is at or after $4. Its previous bind is the later of its earlier bind
-- on the same handle and its last bind on the handle this bind retired: the
-- contract emits that `handle_retired` in the bind's own transaction, at most
-- two logs before it.
WITH RECURSIVE i AS (
    SELECT * FROM unnest($1::int[], $2::text[], $3::bytea[]) AS i (n, kind, key)
), handle_bind AS (
    -- Each handle node's last bind before $4 on each chain.
    SELECT i.n, b.chain_id, b.id_node, b.block_number, b.log_index
    FROM i
    JOIN names.handles h ON h.handle_node = i.key
    CROSS JOIN LATERAL (
        SELECT b.chain_id, b.id_node, b.block_number, b.log_index
        FROM names.events b
        WHERE b.handle_node = h.handle_node AND b.chain_id = h.chain_id
          AND b.kind = 'identity_bound' AND b.block_time < $4
        ORDER BY b.block_number DESC, b.log_index DESC
        LIMIT 1) b
    WHERE i.kind = 'handle_node'
), start AS (
    -- The identities to walk: an id node's on each chain, and the one behind
    -- each handle's last bind, which must be where its walk ends.
    SELECT i.n, i.kind, o.chain_id, o.id_node, o.handle_node,
           NULL::bigint AS end_block, NULL::bigint AS end_log
    FROM i
    JOIN names.ids o ON o.id_node = i.key
    WHERE i.kind = 'id_node'
    UNION ALL
    SELECT h.n, 'handle_node', o.chain_id, o.id_node, o.handle_node,
           h.block_number, h.log_index
    FROM handle_bind h
    JOIN names.ids o ON o.chain_id = h.chain_id AND o.id_node = h.id_node
), walk AS (
    SELECT s.n, s.kind, s.end_block, s.end_log, b.*
    FROM start s
    CROSS JOIN LATERAL (
        SELECT b.chain_id, b.id_node, b.handle_node, b.holder, b.tx_hash,
               b.block_number, b.log_index, b.block_time
        FROM names.events b
        WHERE b.handle_node = s.handle_node AND b.chain_id = s.chain_id
          AND b.kind = 'identity_bound' AND b.id_node = s.id_node
        ORDER BY b.block_number DESC, b.log_index DESC
        LIMIT 1) b
    UNION ALL
    SELECT w.n, w.kind, w.end_block, w.end_log, p.*
    FROM walk w
    CROSS JOIN LATERAL (
        SELECT p.*
        FROM (
            (SELECT b.chain_id, b.id_node, b.handle_node, b.holder, b.tx_hash,
                    b.block_number, b.log_index, b.block_time
             FROM names.events b
             WHERE b.handle_node = w.handle_node AND b.chain_id = w.chain_id
               AND b.kind = 'identity_bound' AND b.id_node = w.id_node
               AND (b.block_number, b.log_index) < (w.block_number, w.log_index)
             ORDER BY b.block_number DESC, b.log_index DESC
             LIMIT 1)
            UNION ALL
            (SELECT b.chain_id, b.id_node, b.handle_node, b.holder, b.tx_hash,
                    b.block_number, b.log_index, b.block_time
             FROM (
                 -- Fenced: otherwise the planner seeks the chain's retires.
                 SELECT r.chain_id, r.block_number, r.log_index, r.kind,
                        r.handle_node, r.tx_hash
                 FROM names.events r
                 WHERE r.chain_id = w.chain_id
                   AND r.block_number = w.block_number
                   AND r.log_index >= w.log_index - 2
                   AND r.log_index < w.log_index
                 OFFSET 0) r
             CROSS JOIN LATERAL (
                 SELECT b.*
                 FROM names.events b
                 WHERE b.handle_node = r.handle_node AND b.chain_id = r.chain_id
                   AND b.kind = 'identity_bound' AND b.id_node = w.id_node
                   AND (b.block_number, b.log_index) < (r.block_number, r.log_index)
                 ORDER BY b.block_number DESC, b.log_index DESC
                 LIMIT 1) b
             WHERE r.kind = 'handle_retired' AND r.tx_hash = w.tx_hash)
        ) p
        ORDER BY p.block_number DESC, p.log_index DESC
        LIMIT 1) p
    WHERE w.block_time >= $4
)
SELECT r.n AS identifier, r.wallet
FROM (
    SELECT i.n, i.key AS wallet
    FROM i
    WHERE i.kind = 'wallet'
      AND EXISTS (
          SELECT 1
          FROM names.address_events a
          WHERE a.address = i.key AND a.block_time < $4
            AND a.roles && ARRAY['holder', 'sender', 'claimer'])
    UNION
    SELECT w.n, w.holder
    FROM walk w
    WHERE w.block_time < $4
      AND (w.kind = 'id_node'
           OR (w.block_number, w.log_index) = (w.end_block, w.end_log))
) r
ORDER BY r.n, r.wallet
