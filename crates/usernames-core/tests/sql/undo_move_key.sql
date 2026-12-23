-- Every handle of chain $1 moved to chain $2.
UPDATE names.handles SET chain_id = $2 WHERE chain_id = $1
