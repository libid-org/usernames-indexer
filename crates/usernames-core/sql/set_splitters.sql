-- Splitters listed beside a chain's rows, by a replay with its new chain
-- row or by the backfill of added ones: addresses and starts in matching
-- order.
INSERT INTO names.splitters (chain_id, address, from_block)
SELECT $1, address, from_block
FROM unnest($2::bytea[], $3::bigint[]) AS s(address, from_block)
