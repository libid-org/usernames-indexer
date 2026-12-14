-- The splitters a chain's rows were read from, oldest start first.
SELECT address, from_block
FROM names.splitters
WHERE chain_id = $1
ORDER BY from_block
