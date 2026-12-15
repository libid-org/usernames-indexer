-- The block hashes kept for chain $1, newest first: the walk to a fork.
SELECT block_number, block_hash
FROM names.blocks
WHERE chain_id = $1
ORDER BY block_number DESC
