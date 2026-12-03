-- What each entry's wallets sent in [$3, $4), by entry, chain and listed
-- token:
-- a forward, at its block, for its amount, to the holder it paid; and a
-- wallet's deposits a claim released, at the claim's block, for what the
-- wallet still had booked in that round (its deposits less its refunds), to
-- the claimer. A payment to a wallet of the same entry is the person paying
-- itself, and a referral splitter's sends are paid referrals: neither counts.
-- Every token and amount counts; a token the request lists ($5 chain ids,
-- $6 addresses) gets its own row, and a chain's other tokens share one row
-- with no token, so tokens nobody listed add no rows. A row with no chain
-- counts the distinct wallets paid over every chain.
--
-- Each wallet seeks its own history in the period; a claim seeks the
-- round's first deposit, then the wallet's deposits and refunds in that
-- round from its own history between that deposit and the claim.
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
), sends AS MATERIALIZED (
    -- Materialized: the wallet's own sends drive the claims' seeks below.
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
    SELECT s.entry, s.chain_id, s.token,
           CASE WHEN s.kind = 'forwarded' THEN s.amount ELSE c.net END AS amount,
           CASE WHEN s.kind = 'forwarded' THEN s.holder ELSE s.claimer END AS counterparty
    FROM sends s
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
       count(*) AS count,
       sum(m.amount)::text AS amount,
       count(DISTINCT m.counterparty) AS counterparties
FROM (
    SELECT m.entry, m.chain_id, m.amount, m.counterparty,
           CASE WHEN (m.chain_id, m.token) IN (SELECT chain_id, token FROM listed)
                THEN m.token END AS token
    FROM moves m) m
WHERE m.amount > 0
  AND NOT EXISTS (
      SELECT 1 FROM e o WHERE o.entry = m.entry AND o.wallet = m.counterparty)
GROUP BY GROUPING SETS ((m.entry, m.chain_id, m.token), (m.entry))
ORDER BY m.entry, m.chain_id NULLS FIRST, m.token NULLS FIRST
