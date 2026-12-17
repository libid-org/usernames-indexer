-- Withdraw a final block at or above $3: a reorg replaced every kept block
-- (any block, $3 = 0), or a poll behind the newest kept block matched only
-- the kept block before $3. No block of the index there is known final until a window, or a
-- poll over a vouched cursor, stores one.
UPDATE names.chains SET final_block = NULL
WHERE chain_id = $1 AND writer = $2 AND final_block >= $3
