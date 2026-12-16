-- How many payments each entry's wallets received in [$3, $4), one row per
-- entry: a forward that paid the wallet as holder, at its block; and each
-- deposit a claim the wallet made delivered, at the claim's block. A refund
-- takes back its sender's whole contribution to the round, so a deposit
-- made before its sender's last refund in the round was not delivered. A
-- payment from a wallet of the same entry is the person paying itself, and
-- a referral splitter's deposits and forwards on its own chain are paid
-- referrals: neither counts. Every token and amount counts.
--
-- Each wallet seeks its own history in the period; a claim reads its round's
-- deposits by the round's key, and each sender's last refund once, from the
-- node's history between the round's first deposit and the claim.
WITH e AS MATERIALIZED (
    SELECT DISTINCT entry, wallet
    FROM unnest($1::int[], $2::bytea[]) AS e (entry, wallet)
), splitters AS MATERIALIZED (
    SELECT chain_id, address
    FROM names.splitters
), paid AS MATERIALIZED (
    -- Materialized: the wallet's own payments drive the claims' seeks below.
    SELECT e.entry, x.chain_id, x.block_time, x.kind, x.handle_node, x.token,
           x.round, x.sender
    FROM e
    CROSS JOIN LATERAL (
        SELECT a.chain_id, a.block_number, a.log_index
        FROM names.address_events a
        WHERE a.address = e.wallet
          AND a.block_time >= $3 AND a.block_time < $4
          AND ('holder' = ANY (a.roles) OR 'claimer' = ANY (a.roles))) a
    JOIN names.events x
      ON x.chain_id = a.chain_id AND x.block_number = a.block_number
     AND x.log_index = a.log_index
    WHERE (x.kind = 'forwarded' AND x.holder = e.wallet)
       OR (x.kind = 'claimed' AND x.claimer = e.wallet)
), moves AS (
    SELECT p.entry, p.chain_id, p.sender
    FROM paid p
    WHERE p.kind = 'forwarded'
    UNION ALL
    SELECT p.entry, p.chain_id, d.sender
    FROM paid p
    CROSS JOIN LATERAL (
        SELECT f.block_time
        FROM names.events f
        WHERE f.handle_node = p.handle_node AND f.chain_id = p.chain_id
          AND f.token = p.token AND f.round = p.round AND f.kind = 'deposited'
        ORDER BY f.block_number, f.log_index
        LIMIT 1) f
    CROSS JOIN LATERAL (
        SELECT d.sender
        FROM names.events d
        LEFT JOIN (
            -- Each sender's last refund in the round, once per claim.
            SELECT DISTINCT ON (r.sender) r.sender, r.block_number, r.log_index
            FROM (
                -- The node's history in the round, fenced by OFFSET 0: given
                -- the chain, token and kind, the planner reads every refund
                -- of the coin on the chain in the round's time instead.
                SELECT r.*
                FROM names.events r
                WHERE r.handle_node = p.handle_node
                  AND r.block_time >= f.block_time AND r.block_time <= p.block_time
                OFFSET 0) r
            WHERE r.chain_id = p.chain_id AND r.kind = 'refunded'
              AND r.token = p.token AND r.round = p.round
            ORDER BY r.sender, r.block_number DESC, r.log_index DESC) l
          ON l.sender = d.sender
        WHERE d.handle_node = p.handle_node AND d.chain_id = p.chain_id
          AND d.token = p.token AND d.round = p.round AND d.kind = 'deposited'
          AND (l.sender IS NULL
               OR (d.block_number, d.log_index) > (l.block_number, l.log_index))) d
    WHERE p.kind = 'claimed'
)
SELECT m.entry, count(*) AS count
FROM moves m
WHERE (m.chain_id, m.sender) NOT IN (SELECT chain_id, address FROM splitters)
  AND NOT EXISTS (
      SELECT 1 FROM e o WHERE o.entry = m.entry AND o.wallet = m.sender)
GROUP BY m.entry
ORDER BY m.entry
