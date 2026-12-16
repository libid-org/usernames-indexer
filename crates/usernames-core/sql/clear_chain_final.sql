-- The chain stopped for a replay: a reorg replaced every kept block, so no
-- block of the index is known final until a replay or a window stores one.
UPDATE names.chains SET final_block = NULL
WHERE chain_id = $1 AND writer = $2
