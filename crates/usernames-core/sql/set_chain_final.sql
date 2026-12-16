-- While the process runs the final block only rises, across sessions an
-- error ended too: an endpoint behind another one answers an older head, and
-- a block once read as final stays final. GREATEST skips a NULL, so the first
-- write after a process start (claim_chain.sql clears it) sets it.
UPDATE names.chains SET final_block = GREATEST(final_block, $3)
WHERE chain_id = $1 AND writer = $2
