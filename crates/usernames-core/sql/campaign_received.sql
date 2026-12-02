-- What each entry's wallets received in [$3, $4), by entry, chain and token:
-- a forward that paid the wallet as holder, at its block, for its amount,
-- from its sender; and a claim the wallet made, at the claim's block, for
-- what each sender still had booked in the claimed round (deposits less
-- refunds), from that sender. A payment from a wallet of the same entry is
-- the person paying itself, and a referral splitter's deposits and forwards
-- are paid referrals: neither counts. Only the chain's coin ($7) and the
-- named tokens ($5, $6 pairwise) count. A row with no token counts the
-- distinct wallets paying on that chain.
--
-- Each wallet seeks its own history in the period; a claim reads its round's
-- deposits by the round's key, and the refunds by the node's history between
-- the round's first deposit and the claim.
WITH e AS MATERIALIZED (
    SELECT DISTINCT entry, wallet
    FROM unnest($1::int[], $2::bytea[]) AS e (entry, wallet)
), k AS MATERIALIZED (
    SELECT chain_id, $7::bytea AS token FROM names.chains
    UNION
    SELECT chain_id, token FROM unnest($5::bigint[], $6::bytea[]) AS k (chain_id, token)
), splitters AS MATERIALIZED (
    SELECT referral_splitter AS wallet
    FROM names.chains
    WHERE referral_splitter IS NOT NULL
), paid AS MATERIALIZED (
    -- Materialized: joined to k inside, the planner drives from every
    -- event of the coin on the chain instead of the wallet's history.
    SELECT e.entry, e.wallet, x.*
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
), listed AS (
    SELECT p.*
    FROM paid p
    WHERE (p.chain_id, p.token) IN (SELECT chain_id, token FROM k)
), moves AS (
    SELECT p.entry, p.chain_id, p.token, p.amount, p.sender AS counterparty
    FROM listed p
    WHERE p.kind = 'forwarded'
    UNION ALL
    SELECT p.entry, p.chain_id, p.token, n.net, n.sender
    FROM listed p
    CROSS JOIN LATERAL (
        SELECT f.block_time
        FROM names.events f
        WHERE f.handle_node = p.handle_node AND f.chain_id = p.chain_id
          AND f.token = p.token AND f.round = p.round AND f.kind = 'deposited'
        ORDER BY f.block_number, f.log_index
        LIMIT 1) f
    CROSS JOIN LATERAL (
        SELECT s.sender, sum(s.net) AS net
        FROM (
            SELECT d.sender, d.amount AS net
            FROM names.events d
            WHERE d.handle_node = p.handle_node AND d.chain_id = p.chain_id
              AND d.token = p.token AND d.round = p.round AND d.kind = 'deposited'
            UNION ALL
            SELECT r.sender, -r.released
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
        ) s
        GROUP BY s.sender) n
    WHERE p.kind = 'claimed'
)
SELECT m.entry, m.chain_id, m.token, count(*) AS count, sum(m.amount)::text AS amount,
       count(DISTINCT m.counterparty) AS counterparties
FROM moves m
WHERE m.amount > 0
  AND m.counterparty NOT IN (SELECT wallet FROM splitters)
  AND NOT EXISTS (
      SELECT 1 FROM e o WHERE o.entry = m.entry AND o.wallet = m.counterparty)
GROUP BY GROUPING SETS ((m.entry, m.chain_id, m.token), (m.entry, m.chain_id))
ORDER BY m.entry, m.chain_id, m.token NULLS FIRST
