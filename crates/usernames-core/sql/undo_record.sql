-- The rest of this transaction is chain $1's window from its cursor through
-- block $2, and records its undo. The chain's first window covers every
-- block before it: the chain has no row then.
WITH recording AS (
    INSERT INTO names.undo_windows (chain_id, through, from_block)
    SELECT chain_id, $2, coalesce(cursor + 1, 0)
    FROM names.chains
    WHERE chain_id = $1
    RETURNING chain_id, through
)
SELECT set_config('names.undo', format('%s:%s', chain_id, through), true)
FROM recording
