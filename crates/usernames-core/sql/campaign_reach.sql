-- The wallets each identifier reaches now, as (identifier, wallet) rows: a
-- wallet itself once it acted as holder, sender or claimer (a fee receiver
-- or a recipient is named by whoever sends); an id node's holder on each chain;
-- a handle node's holder on each chain, none once retired. $1 numbers the
-- identifiers, $2 says what each key is, $3 holds the keys.
SELECT i.n AS identifier, w.wallet
FROM unnest($1::int[], $2::text[], $3::bytea[]) AS i (n, kind, key)
CROSS JOIN LATERAL (
    SELECT i.key AS wallet
    WHERE i.kind = 'wallet'
      AND EXISTS (
          SELECT 1
          FROM names.address_events a
          WHERE a.address = i.key
            AND a.roles && ARRAY['holder', 'sender', 'claimer'])
    UNION
    SELECT o.owner
    FROM names.ids o
    WHERE i.kind = 'id_node' AND o.id_node = i.key
    UNION
    SELECT h.owner
    FROM names.handles h
    WHERE i.kind = 'handle_node' AND h.handle_node = i.key AND h.owner IS NOT NULL
) w
ORDER BY i.n, w.wallet
