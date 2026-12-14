-- A new writer for a chain whose rows it keeps. Nothing is final until
-- its first poll: the previous writer's final block came from its own
-- `FINALITY` rule.
UPDATE names.chains SET writer = nextval('names.chain_writers'), final_block = NULL
WHERE chain_id = $1
RETURNING writer
