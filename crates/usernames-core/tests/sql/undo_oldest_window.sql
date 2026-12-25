-- The first block chain $1's undo covers.
SELECT min(from_block) FROM names.undo_windows WHERE chain_id = $1
