-- What each entry's wallets paid in [$3, $4), one row per entry:
-- - transfers: every forward and deposit a wallet sent, at its block, in any
--   token and amount; a later refund leaves it counted;
-- - new_people: the distinct handles it deposited to; the escrow holds a
--   payment only for a node nobody holds at the payment's block;
-- - joined: the distinct identities (id nodes) whose holder claimed the
--   round of one of those deposits before $4: a renamed account is one
--   person, whatever handles it held;
-- - active: of the joined, those whose claimer sent a forward or deposit of
--   its own after its claim and before $4.
-- A forward to a wallet of the same entry, or a deposit whose round a wallet
-- of the same entry claimed, is the person paying itself and counts
-- nowhere; a referral splitter's sends are paid referrals.
--
-- Each wallet seeks its own sends in the period. A deposit's round is
-- claimed only by a holder, who bound the node after the deposit: the
-- deposit seeks those binds by `events_binds_idx`, then each binder's
-- claims in its own history. Each claimer seeks one payment in its own
-- history. Nothing reads a node's deposits, which anyone can grow.
WITH e AS MATERIALIZED (
    SELECT DISTINCT entry, wallet
    FROM unnest($1::int[], $2::bytea[]) AS e (entry, wallet)
), splitters AS MATERIALIZED (
    SELECT referral_splitter AS wallet
    FROM names.chains
    WHERE referral_splitter IS NOT NULL
), pays AS MATERIALIZED (
    -- Materialized: the wallet's own sends drive the seeks below.
    SELECT e.entry, x.chain_id, x.block_number, x.log_index, x.kind,
           x.handle_node, x.token, x.round, x.holder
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
     AND x.kind IN ('forwarded', 'deposited') AND x.sender = e.wallet
    WHERE e.wallet NOT IN (SELECT wallet FROM splitters)
), settled AS MATERIALIZED (
    -- Each pay with whom it reached: a forward's holder, or the wallet that
    -- claimed a deposit's round before $4, if any.
    SELECT p.entry, p.kind, p.handle_node, p.holder AS payee,
           NULL::bytea AS id_node, NULL::bigint AS claim_chain,
           NULL::bigint AS claim_block, NULL::bigint AS claim_log,
           NULL::bigint AS claimed_at
    FROM pays p
    WHERE p.kind = 'forwarded'
    UNION ALL
    SELECT p.entry, p.kind, p.handle_node, c.claimer, c.id_node, c.chain_id,
           c.block_number, c.log_index, c.block_time
    FROM pays p
    LEFT JOIN LATERAL (
        -- Each step fenced by OFFSET 0: otherwise the planner walks the
        -- chain's claims of the token instead.
        SELECT c.claimer, b.id_node, c.chain_id, c.block_number, c.log_index,
               c.block_time
        FROM (
            SELECT b.holder, b.id_node, b.block_time
            FROM names.events b
            WHERE b.handle_node = p.handle_node AND b.chain_id = p.chain_id
              AND b.kind = 'identity_bound'
              AND (b.block_number, b.log_index) > (p.block_number, p.log_index)
              AND b.block_time < $4
            OFFSET 0) b
        CROSS JOIN LATERAL (
            SELECT a.chain_id, a.block_number, a.log_index
            FROM names.address_events a
            WHERE a.address = b.holder
              AND a.block_time >= b.block_time AND a.block_time < $4
              AND 'claimer' = ANY (a.roles)
            OFFSET 0) a
        CROSS JOIN LATERAL (
            SELECT c.*
            FROM names.events c
            WHERE c.chain_id = a.chain_id AND c.block_number = a.block_number
              AND c.log_index = a.log_index
            OFFSET 0) c
        WHERE c.kind = 'claimed' AND c.claimer = b.holder
          AND c.handle_node = p.handle_node AND c.chain_id = p.chain_id
          AND c.token = p.token AND c.round = p.round
        LIMIT 1) c ON true
    WHERE p.kind = 'deposited'
), kept AS (
    SELECT s.*
    FROM settled s
    WHERE NOT EXISTS (
        SELECT 1 FROM e o WHERE o.entry = s.entry AND o.wallet = s.payee)
), joined AS (
    -- Each joined identity's claimer at its first claim, checked once.
    SELECT DISTINCT ON (k.entry, k.id_node, k.payee)
           k.entry, k.id_node, k.payee, k.claim_chain, k.claim_block,
           k.claim_log, k.claimed_at
    FROM kept k
    WHERE k.kind = 'deposited' AND k.payee IS NOT NULL
    ORDER BY k.entry, k.id_node, k.payee, k.claimed_at, k.claim_chain,
             k.claim_block, k.claim_log
), active AS MATERIALIZED (
    -- Materialized: one check per joined identity and claimer, never one per
    -- pay the final grouping reads.
    SELECT j.entry, count(DISTINCT j.id_node) AS active
    FROM joined j
    WHERE EXISTS (
        SELECT 1
        FROM names.address_events a
        JOIN names.events x
          ON x.chain_id = a.chain_id AND x.block_number = a.block_number
         AND x.log_index = a.log_index
         AND x.kind IN ('forwarded', 'deposited') AND x.sender = j.payee
        WHERE a.address = j.payee
          AND a.block_time >= j.claimed_at AND a.block_time < $4
          AND 'sender' = ANY (a.roles)
          -- After the claim: a later second, or later on the claim's chain.
          AND (a.block_time > j.claimed_at
               OR (a.chain_id = j.claim_chain
                   AND (a.block_number, a.log_index) > (j.claim_block, j.claim_log))))
    GROUP BY j.entry
)
SELECT k.entry,
       count(*) AS transfers,
       count(DISTINCT k.handle_node) FILTER (WHERE k.kind = 'deposited') AS new_people,
       count(DISTINCT k.id_node) AS joined,
       coalesce(max(a.active), 0) AS active
FROM kept k
LEFT JOIN active a ON a.entry = k.entry
GROUP BY k.entry
ORDER BY k.entry
