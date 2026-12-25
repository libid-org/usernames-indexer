-- Every handle of chain $1 retired.
UPDATE names.handles SET owner = NULL WHERE chain_id = $1
