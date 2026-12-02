-- What each entry's wallets sent in [$3, $4), by entry, chain and token:
-- a forward, at its block, for its amount, to the holder it paid; and a
-- wallet's deposits a claim released, at the claim's block, for what the
-- wallet still had booked in that round (its deposits less its refunds), to
-- the claimer. A payment to a wallet of the same entry is the person paying
-- itself, and a referral splitter's sends are paid referrals: neither counts.
-- Only the listed tokens count ($5, $6 pairwise, the chain's coin among
-- them), since anybody can send a token they wrote; a payment under its
-- token's minimum ($7) adds to the amount but not to the count or the
-- counterparties, since dust costs only gas. A row with no token counts the
-- distinct wallets paid on that chain.
--
-- Each wallet seeks its own history in the period; a claim seeks the
-- round's first deposit, then the wallet's deposits and refunds in that
-- round from its own history between that deposit and the claim.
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
), sends AS MATERIALIZED (
    -- Materialized: joined to k inside, the planner drives from every event
    -- of a listed token on the chain instead of the wallet's history.
    SELECT e.entry, e.wallet, x.chain_id, x.block_time, x.kind, x.handle_node,
           x.token, x.round, x.amount, x.holder, x.claimer
    FROM e
    CROSS JOIN LATERAL (
        SELECT a.chain_id, a.block_number, a.log_index
        FROM names.address_events a
        WHERE a.address = e.wallet
          AND a.block_time >= $3 AND a.block_time < $4
          AND 'sender' = ANY (a.roles)) a
    JOIN names.events x
      ON x.chain_id = a.chain_id AND x.block_number = a.block_number
     AND x.log_index = a.log_index
     AND x.kind IN ('forwarded', 'claimed')
    WHERE e.wallet NOT IN (SELECT wallet FROM splitters)
), moves AS (
    SELECT s.entry, s.chain_id, s.token, k.minimum,
           CASE WHEN s.kind = 'forwarded' THEN s.amount ELSE c.net END AS amount,
           CASE WHEN s.kind = 'forwarded' THEN s.holder ELSE s.claimer END AS counterparty
    FROM sends s
    JOIN k ON k.chain_id = s.chain_id AND k.token = s.token
    -- The wallet's booking in the claimed round: its deposits, less what
    -- its refunds took back since the round's first deposit.
    LEFT JOIN LATERAL (
        SELECT sum(CASE WHEN r.kind = 'deposited' THEN r.amount ELSE -r.released END) AS net
        FROM (
            -- The wallet's own history from the round's first deposit to
            -- the claim, fenced by OFFSET 0: otherwise the planner reads
            -- every refund of the token on the chain, or the round's whole
            -- deposit list, for each wallet.
            SELECT b.chain_id, b.block_number, b.log_index
            FROM names.address_events b
            WHERE b.address = s.wallet
              AND b.block_time >= (
                  SELECT f.block_time
                  FROM names.events f
                  WHERE f.handle_node = s.handle_node AND f.chain_id = s.chain_id
                    AND f.token = s.token AND f.round = s.round
                    AND f.kind = 'deposited'
                  ORDER BY f.block_number, f.log_index
                  LIMIT 1)
              AND b.block_time <= s.block_time
              AND 'sender' = ANY (b.roles)
            OFFSET 0) b
        CROSS JOIN LATERAL (
            -- Each row by its key alone, fenced likewise.
            SELECT r.kind, r.amount, r.released, r.sender, r.handle_node,
                   r.chain_id, r.token, r.round
            FROM names.events r
            WHERE r.chain_id = b.chain_id AND r.block_number = b.block_number
              AND r.log_index = b.log_index
            OFFSET 0) r
        WHERE r.kind IN ('deposited', 'refunded') AND r.sender = s.wallet
          AND r.handle_node = s.handle_node AND r.chain_id = s.chain_id
          AND r.token = s.token AND r.round = s.round
          AND s.kind = 'claimed') c ON true
)
SELECT m.entry, m.chain_id, m.token,
       count(*) FILTER (WHERE m.amount >= m.minimum) AS count,
       sum(m.amount)::text AS amount,
       count(DISTINCT m.counterparty) FILTER (WHERE m.amount >= m.minimum) AS counterparties
FROM moves m
WHERE m.amount > 0
  AND NOT EXISTS (
      SELECT 1 FROM e o WHERE o.entry = m.entry AND o.wallet = m.counterparty)
GROUP BY GROUPING SETS ((m.entry, m.chain_id, m.token), (m.entry, m.chain_id))
ORDER BY m.entry, m.chain_id, m.token NULLS FIRST
