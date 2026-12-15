-- Chain $1 as migration 002 leaves a chain an earlier release indexed: no
-- kept block hash and no final block.
WITH forgotten AS (
    DELETE FROM names.blocks WHERE chain_id = $1
)
UPDATE names.chains SET final_block = NULL WHERE chain_id = $1
