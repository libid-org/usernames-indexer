-- The blocks whose hashes chain $1 keeps, oldest first.
SELECT block_number FROM names.blocks WHERE chain_id = $1 ORDER BY block_number
