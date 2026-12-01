-- What a chain row kept through migration 002, and the snapshot it has yet
-- to read.
SELECT cursor, bind_fee::text, protocol_block IS NULL AND platforms IS NULL
FROM names.chains
WHERE chain_id = $1
