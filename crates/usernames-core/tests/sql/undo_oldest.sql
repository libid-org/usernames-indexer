-- The oldest window any undo row of chain $1 is of.
SELECT min(through) FROM names.undo WHERE chain_id = $1
