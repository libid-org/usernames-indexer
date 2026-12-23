-- A new writer for a chain whose rows it keeps, which the fold rule check
-- names from now on: whether the rollups held the journal by fold rule $2
-- and no other writer claimed the chain since the last check, and whether
-- every writer since the last claim here records its undo. Nothing is
-- final until its first poll: the previous writer's final block came from
-- its own `FINALITY` rule.
WITH known AS (
    SELECT coalesce(stats_rule = $2 AND stats_writer = writer, false) AS folded,
           coalesce(undo_writer = writer, false) AS recorded
    FROM names.chains
    WHERE chain_id = $1
), claimed AS (
    UPDATE names.chains
    SET writer = next.writer, stats_writer = next.writer, undo_writer = next.writer,
        final_block = NULL
    FROM (SELECT nextval('names.chain_writers') AS writer) next
    WHERE chain_id = $1
    RETURNING next.writer
)
SELECT claimed.writer, known.folded, known.recorded
FROM claimed, known
