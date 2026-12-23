-- Chain $1's undo, all of it: a write outside block order leaves every image
-- in it older than the row it would put back.
WITH windows AS (DELETE FROM names.undo_windows WHERE chain_id = $1)
DELETE FROM names.undo WHERE chain_id = $1
