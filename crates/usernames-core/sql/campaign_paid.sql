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
-- claimed only by a holder, who bound the node after the deposit: each node
-- deposited to seeks those binds by `events_binds_idx`, each distinct binder
-- reads its claims in its own history once, and the deposits join those
-- claims by round. Each claimer seeks one payment in its own history.
-- Nothing reads a node's deposits, which anyone can grow, and no deposit
-- reads a claim history of its own.
WITH e AS MATERIALIZED (
    SELECT DISTINCT entry, wallet
    FROM unnest($1::int[], $2::bytea[]) AS e (entry, wallet)
), splitters AS MATERIALIZED (
    SELECT referral_splitter AS wallet
    FROM names.chains
    WHERE referral_splitter IS NOT NULL
), pays AS MATERIALIZED (
    -- Materialized: the wallet's own sends drive the seeks below. Each step
    -- fenced by OFFSET 0: otherwise the planner reads every payment and
    -- seeks its sender's history for each.
    SELECT e.entry, x.chain_id, x.block_number, x.log_index, x.kind,
           x.handle_node, x.token, x.round, x.holder
    FROM e
    CROSS JOIN LATERAL (
        SELECT a.chain_id, a.block_number, a.log_index
        FROM names.address_events a
        WHERE a.address = e.wallet
          AND a.block_time >= $3 AND a.block_time < $4
          AND 'sender' = ANY (a.roles)
        OFFSET 0) a
    CROSS JOIN LATERAL (
        SELECT x.*
        FROM names.events x
        WHERE x.chain_id = a.chain_id AND x.block_number = a.block_number
          AND x.log_index = a.log_index
        OFFSET 0) x
    WHERE x.kind IN ('forwarded', 'deposited') AND x.sender = e.wallet
      AND e.wallet NOT IN (SELECT wallet FROM splitters)
), nodes AS MATERIALIZED (
    -- Each node deposited to, at its first deposit.
    SELECT DISTINCT ON (p.chain_id, p.handle_node)
           p.chain_id, p.handle_node, p.block_number, p.log_index
    FROM pays p
    WHERE p.kind = 'deposited'
    ORDER BY p.chain_id, p.handle_node, p.block_number, p.log_index
), binders AS MATERIALIZED (
    -- Each wallet that bound one of those nodes after its first deposit and
    -- before $4, from its earliest such bind: only the holder claims, and
    -- nobody held the node at a deposit. Each bind needs a proof.
    SELECT b.holder, min(b.block_time) AS since
    FROM nodes n
    CROSS JOIN LATERAL (
        SELECT b.holder, b.block_time
        FROM names.events b
        WHERE b.handle_node = n.handle_node AND b.chain_id = n.chain_id
          AND b.kind = 'identity_bound'
          AND (b.block_number, b.log_index) > (n.block_number, n.log_index)
          AND b.block_time < $4
        OFFSET 0) b
    GROUP BY b.holder
), claimed AS MATERIALIZED (
    -- Each binder's claims before $4, its history read once.
    SELECT c.chain_id, c.handle_node, c.token, c.round, c.claimer,
           c.block_number, c.log_index, c.block_time
    FROM binders d
    CROSS JOIN LATERAL (
        -- Fenced: otherwise the planner walks the chain's claims instead.
        SELECT a.chain_id, a.block_number, a.log_index
        FROM names.address_events a
        WHERE a.address = d.holder
          AND a.block_time >= d.since AND a.block_time < $4
          AND 'claimer' = ANY (a.roles)
        OFFSET 0) a
    CROSS JOIN LATERAL (
        SELECT c.*
        FROM names.events c
        WHERE c.chain_id = a.chain_id AND c.block_number = a.block_number
          AND c.log_index = a.log_index
        OFFSET 0) c
    WHERE c.kind = 'claimed' AND c.claimer = d.holder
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
    SELECT d.entry, d.kind, d.handle_node, d.claimer, i.id_node, d.chain_id,
           d.claim_block, d.claim_log, d.claimed_at
    FROM (
        -- Each deposit beside its round's one claim: a partition per round,
        -- however the planner estimates the two sides.
        SELECT u.entry, u.kind, u.chain_id, u.handle_node,
               (array_agg(u.claimer) FILTER (WHERE u.kind = 'claimed') OVER r)[1]
                   AS claimer,
               (array_agg(u.block_number) FILTER (WHERE u.kind = 'claimed') OVER r)[1]
                   AS claim_block,
               (array_agg(u.log_index) FILTER (WHERE u.kind = 'claimed') OVER r)[1]
                   AS claim_log,
               (array_agg(u.block_time) FILTER (WHERE u.kind = 'claimed') OVER r)[1]
                   AS claimed_at
        FROM (
            SELECT p.entry, p.kind, p.chain_id, p.handle_node, p.token, p.round,
                   NULL::bytea AS claimer,
                   NULL::bigint AS block_number, NULL::bigint AS log_index,
                   NULL::bigint AS block_time
            FROM pays p
            WHERE p.kind = 'deposited'
            UNION ALL
            SELECT NULL, 'claimed', c.chain_id, c.handle_node, c.token, c.round,
                   c.claimer, c.block_number, c.log_index,
                   c.block_time
            FROM claimed c
        ) u
        WINDOW r AS (PARTITION BY u.chain_id, u.handle_node, u.token, u.round)
    ) d
    LEFT JOIN LATERAL (
        -- The claim's identity: the claimer's latest bind before it.
        SELECT b.id_node
        FROM names.events b
        WHERE b.handle_node = d.handle_node AND b.chain_id = d.chain_id
          AND b.kind = 'identity_bound' AND b.holder = d.claimer
          AND (b.block_number, b.log_index) < (d.claim_block, d.claim_log)
        ORDER BY b.block_number DESC, b.log_index DESC
        LIMIT 1) i ON true
    WHERE d.kind = 'deposited'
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
