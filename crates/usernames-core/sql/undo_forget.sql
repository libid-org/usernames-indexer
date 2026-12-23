-- What chain $1 keeps of the blocks above $2, but the derived rows: their
-- journal, their hashes and the undo of their windows. A final block above
-- $2 goes too, as in roll_back_chain.sql.
WITH events AS (DELETE FROM names.events WHERE chain_id = $1 AND block_number > $2),
     blocks AS (DELETE FROM names.blocks WHERE chain_id = $1 AND block_number > $2),
     undo AS (DELETE FROM names.undo WHERE chain_id = $1 AND through > $2),
     windows AS (DELETE FROM names.undo_windows WHERE chain_id = $1 AND through > $2)
UPDATE names.chains SET final_block = NULL
WHERE chain_id = $1 AND final_block > $2
