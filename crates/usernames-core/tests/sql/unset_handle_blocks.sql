-- The chain's handles as v0.17.1 inserts them after 002: its insert names no
-- block.
UPDATE names.handles SET block = NULL WHERE chain_id = $1
