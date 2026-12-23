-- The hash of a committed window's last block, then what no rollback needs
-- any more: every older hash but the newest at or $4 blocks below the
-- chain's final block, and the undo of the windows through it. A walk to a
-- fork goes no further back than that hash, and a rollback to it undoes the
-- windows above it. The insert is not visible to the delete, so the new
-- block counts beside the stored ones.
WITH recorded AS (
    INSERT INTO names.blocks (chain_id, block_number, block_hash)
    VALUES ($1, $2, $3)
    ON CONFLICT (chain_id, block_number) DO UPDATE SET block_hash = EXCLUDED.block_hash
), oldest AS (
    SELECT max(kept.block_number) AS block
    FROM (
        SELECT block_number FROM names.blocks WHERE chain_id = $1
        UNION ALL
        SELECT $2
    ) kept
    JOIN names.chains c ON c.chain_id = $1
    WHERE kept.block_number <= c.final_block - $4
), windows AS (
    DELETE FROM names.undo_windows
    WHERE chain_id = $1 AND through <= (SELECT block FROM oldest)
), undo AS (
    DELETE FROM names.undo
    WHERE chain_id = $1 AND through <= (SELECT block FROM oldest)
)
DELETE FROM names.blocks
WHERE chain_id = $1 AND block_number < (SELECT block FROM oldest)
