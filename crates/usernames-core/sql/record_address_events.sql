-- One event in the history of every address it involves: the addresses and
-- the roles in matching order, an address once for each role. An address gets
-- one row with each of its roles once, in the order first named, so a payer
-- that refunds to itself lists the refund once, as sender and recipient.
INSERT INTO names.address_events
    (chain_id, address, block_time, block_number, log_index, roles)
SELECT $1, address, $4, $5, $6, array_agg(role ORDER BY named)
FROM (
    SELECT address, role, min(position) AS named
    FROM unnest($2::bytea[], $3::text[])
        WITH ORDINALITY AS p(address, role, position)
    GROUP BY address, role
) AS parties
GROUP BY address
ON CONFLICT (chain_id, address, block_time, block_number, log_index) DO NOTHING
