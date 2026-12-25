-- The claim of chain $1 by v0.20.4, which records no undo.
UPDATE names.chains
SET writer = next.writer, stats_writer = next.writer, final_block = NULL
FROM (SELECT nextval('names.chain_writers') AS writer) next
WHERE chain_id = $1
