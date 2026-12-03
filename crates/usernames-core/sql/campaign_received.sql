-- What each entry's wallets received in [$3, $4), by entry, chain and listed
-- token:
-- a forward that paid the wallet as holder, at its block, for its amount,
-- from its sender; and a claim the wallet made, at the claim's block, for
-- what each sender still had booked in the claimed round (deposits less
-- refunds), from that sender. A payment from a wallet of the same entry is
-- the person paying itself, and a referral splitter's deposits and forwards
-- are paid referrals: neither counts. Every token and amount counts; a
-- token the request lists ($5 chain ids, $6 addresses) gets its own row,
-- and a chain's other tokens share one row with no token. A
-- sender counts as a counterparty only once it held an identity (a `holder`
-- row) in a second before the payment's block: throwaway wallets can pass
-- one payment round through deposit and claim for gas alone, and a bind
-- later in the payment's second came after it. A row with no chain counts
-- the distinct wallets paying over every chain.
--
-- Each wallet seeks its own history in the period; a claim reads its round's
-- deposits by the round's key, and the refunds by the node's history between
-- the round's first deposit and the claim; each entry's distinct senders
-- seek one `holder` row in their own history.
WITH e AS MATERIALIZED (
    SELECT DISTINCT entry, wallet
    FROM unnest($1::int[], $2::bytea[]) AS e (entry, wallet)
), listed AS MATERIALIZED (
    SELECT DISTINCT chain_id, token
    FROM unnest($5::bigint[], $6::bytea[]) AS k (chain_id, token)
), splitters AS MATERIALIZED (
    SELECT referral_splitter AS wallet
    FROM names.chains
    WHERE referral_splitter IS NOT NULL
), paid AS MATERIALIZED (
    -- Materialized: the wallet's own payments drive the claims' seeks below.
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
), moves AS (
    SELECT p.entry, p.chain_id, p.token, p.block_time, p.amount,
           p.sender AS counterparty
    FROM paid p
    WHERE p.kind = 'forwarded'
    UNION ALL
    SELECT p.entry, p.chain_id, p.token, p.block_time, n.net, n.sender
    FROM paid p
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
), scored AS MATERIALIZED (
    SELECT m.entry, m.chain_id, m.token, m.amount, m.counterparty, m.block_time
    FROM moves m
    WHERE m.amount > 0
      AND m.counterparty NOT IN (SELECT wallet FROM splitters)
      AND NOT EXISTS (
          SELECT 1 FROM e o WHERE o.entry = m.entry AND o.wallet = m.counterparty)
)
SELECT s.entry, s.chain_id, s.token, count(*) AS count,
       sum(s.amount)::text AS amount, 0::bigint AS counterparties
FROM (
    SELECT s.entry, s.chain_id, s.amount,
           CASE WHEN (s.chain_id, s.token) IN (SELECT chain_id, token FROM listed)
                THEN s.token END AS token
    FROM scored s) s
GROUP BY s.entry, s.chain_id, s.token
UNION ALL
-- A sender that held an identity before any of its payments held one before
-- its last: one seek per entry and sender.
SELECT c.entry, NULL, NULL, 0, '0',
       count(*) FILTER (WHERE EXISTS (
           SELECT 1
           FROM names.address_events h
           WHERE h.address = c.counterparty AND h.block_time < c.last
             AND 'holder' = ANY (h.roles)))
FROM (
    SELECT entry, counterparty, max(block_time) AS last
    FROM scored
    GROUP BY entry, counterparty) c
GROUP BY c.entry
ORDER BY 1, 2 NULLS FIRST, 3 NULLS FIRST
