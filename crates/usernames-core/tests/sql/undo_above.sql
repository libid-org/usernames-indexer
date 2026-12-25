-- How many undo rows of chain $1 are of a window above block $2.
SELECT count(*) FROM names.undo WHERE chain_id = $1 AND through > $2
