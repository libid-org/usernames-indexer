-- A write never lowers the final block, across sessions an error ended too:
-- an endpoint behind another one answers an older head, and a block once
-- read as final stays final. GREATEST skips a NULL, so the first write after
-- a clear (a process start, a rollback below it, a stop for a replay, a poll
-- behind the newest kept block past the one it matched) sets it.
UPDATE names.chains SET final_block = GREATEST(final_block, $3)
WHERE chain_id = $1 AND writer = $2
