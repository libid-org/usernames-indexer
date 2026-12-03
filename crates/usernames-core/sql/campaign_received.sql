-- What each entry's wallets received in [$3, $4), by entry, chain and token:
-- a forward that paid the wallet as holder, at its block, for its amount,
-- from its sender; and a claim the wallet made, at the claim's block, for
-- what each sender still had booked in the claimed round (deposits less
-- refunds), from that sender. A payment from a wallet of the same entry is
-- the person paying itself, and a referral splitter's deposits and forwards
-- are paid referrals: neither counts. Only the listed tokens count ($5, $6
-- pairwise, the chain's coin among them); a payment under its token's
-- minimum ($7) adds to the amount but not to the count or the
-- counterparties. A sender counts as a counterparty only once it held an
-- identity (a `holder` row) in a second before the payment's block:
-- throwaway wallets can pass one minimum round through deposit and claim for
-- gas alone, and a bind later in the payment's second came after it. A row
-- with no token counts the distinct wallets paying on that chain.
--
-- Each wallet seeks its own history in the period; a claim reads its round's
-- deposits by the round's key, and the refunds by the node's history between
-- the round's first deposit and the claim; each distinct sender seeks its
-- first `holder` row in its own history once.
WITH e AS MATERIALIZED (
    SELECT DISTINCT entry, wallet
    FROM unnest($1::int[], $2::bytea[]) AS e (entry, wallet)
), k AS MATERIALIZED (
    SELECT chain_id, token, max(minimum::numeric) AS minimum
    FROM unnest($5::bigint[], $6::bytea[], $7::text[]) AS k (chain_id, token, minimum)
    GROUP BY chain_id, token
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
    SELECT p.*, k.minimum
    FROM paid p
    JOIN k ON k.chain_id = p.chain_id AND k.token = p.token
), moves AS (
    SELECT p.entry, p.chain_id, p.token, p.minimum, p.block_time, p.amount,
           p.sender AS counterparty
    FROM listed p
    WHERE p.kind = 'forwarded'
    UNION ALL
    SELECT p.entry, p.chain_id, p.token, p.minimum, p.block_time, n.net, n.sender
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
), scored AS MATERIALIZED (
    -- Each payment's sender is tested on its own: a seek that stops at the
    -- first identity it held in a second before the payment.
    SELECT m.entry, m.chain_id, m.token, m.amount, m.minimum, m.counterparty,
           EXISTS (
               SELECT 1
               FROM names.address_events h
               WHERE h.address = m.counterparty AND h.block_time < m.block_time
                 AND 'holder' = ANY (h.roles)) AS identified
    FROM moves m
    WHERE m.amount > 0
      AND m.counterparty NOT IN (SELECT wallet FROM splitters)
      AND NOT EXISTS (
          SELECT 1 FROM e o WHERE o.entry = m.entry AND o.wallet = m.counterparty)
)
SELECT s.entry, s.chain_id, s.token,
       count(*) FILTER (WHERE s.amount >= s.minimum) AS count,
       sum(s.amount)::text AS amount,
       count(DISTINCT s.counterparty) FILTER (WHERE s.amount >= s.minimum AND s.identified)
           AS counterparties
FROM scored s
GROUP BY GROUPING SETS ((s.entry, s.chain_id, s.token), (s.entry, s.chain_id))
ORDER BY s.entry, s.chain_id, s.token NULLS FIRST
