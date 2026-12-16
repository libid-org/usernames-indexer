-- Within a session the final block only rises: an endpoint behind another
-- one answers an older head, and a block once read as final stays final.
-- GREATEST skips a NULL, so the session's first write sets it.
UPDATE names.chains SET final_block = GREATEST(final_block, $3)
WHERE chain_id = $1 AND writer = $2
