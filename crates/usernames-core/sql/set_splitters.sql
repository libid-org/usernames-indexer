-- A replay's splitters, beside its new chain row: addresses and starts in
-- matching order.
INSERT INTO names.splitters (chain_id, address, from_block)
SELECT $1, address, from_block
FROM unnest($2::bytea[], $3::bigint[]) AS s(address, from_block)
