-- An address's unclaimed totals per chain and named token ($2, $3
-- pairwise, and $4, the coin, on every chain): `claimable`, held for nodes
-- it holds on that chain, and `awaiting`, held for its nodes on chains
-- where nobody holds them, as claimable_slots.sql and
-- escrow_awaiting_slots.sql list them; `referred_*`, the held referral
-- shares inside each. Each node seeks each named key by
-- the escrow's primary key, LIMIT 1 keeping it a seek, so tokens nobody
-- named cost nothing however many spam tokens anyone deposited.
WITH n AS MATERIALIZED (
    SELECT DISTINCT handle_node
    FROM names.handles
    WHERE owner = $1
),
k AS (
    SELECT chain_id, $4::bytea AS token FROM names.chains
    UNION
    SELECT chain_id, token FROM unnest($2::bigint[], $3::bytea[]) AS k (chain_id, token)
)
SELECT e.chain_id, e.token,
       COALESCE(SUM(e.held) FILTER (WHERE o.owner = $1), 0)::text AS claimable,
       COALESCE(SUM(e.held) FILTER (WHERE o.owner IS NULL), 0)::text AS awaiting,
       COALESCE(SUM(r.held) FILTER (WHERE o.owner = $1), 0)::text AS referred_claimable,
       COALESCE(SUM(r.held) FILTER (WHERE o.owner IS NULL), 0)::text AS referred_awaiting
FROM n
CROSS JOIN k
CROSS JOIN LATERAL (
    SELECT e.chain_id, e.handle_node, e.token, e.held
    FROM names.escrow_held e
    WHERE e.chain_id = k.chain_id AND e.handle_node = n.handle_node
      AND e.token = k.token AND e.held > 0
    LIMIT 1) e
-- Of that, the referral shares the node's coin slot holds: the splitter
-- pays a share in the coin, and only the holder's claim settles it.
CROSS JOIN LATERAL (
    SELECT SUM(r.share) AS held
    FROM names.referrals r
    WHERE e.token = $4::bytea
      AND r.chain_id = e.chain_id AND r.referrer_node = e.handle_node
      AND r.token = e.token AND r.delivery = 'held') r
-- LIMIT 1 keeps the holder a seek too: the planner takes every node to hold
-- every named key, and would read all handles for a wallet with many.
LEFT JOIN LATERAL (
    SELECT o.owner
    FROM names.handles o
    WHERE o.chain_id = e.chain_id AND o.handle_node = e.handle_node
    LIMIT 1) o ON true
-- A node another wallet holds on a chain is that wallet's claim there.
WHERE o.owner = $1 OR o.owner IS NULL
GROUP BY e.chain_id, e.token
ORDER BY e.chain_id, e.token
