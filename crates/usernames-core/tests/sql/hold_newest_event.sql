-- Chain $1's newest journal row, locked: a rollback by the undo waits here,
-- every derived row put back.
SELECT true FROM names.events
WHERE chain_id = $1
ORDER BY block_number DESC, log_index DESC
LIMIT 1
FOR UPDATE
