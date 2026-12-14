-- The hash of a committed window's last block, then every older hash but the
-- newest at or below the chain's final block: the walk to a fork needs one
-- block the chain cannot have replaced, and no more below it.
WITH recorded AS (
    INSERT INTO names.blocks (chain_id, block_number, block_hash)
    VALUES ($1, $2, $3)
    ON CONFLICT (chain_id, block_number) DO UPDATE SET block_hash = EXCLUDED.block_hash
)
DELETE FROM names.blocks
WHERE chain_id = $1
  AND block_number < (
      SELECT max(kept.block_number)
      FROM names.blocks kept
      JOIN names.chains c ON c.chain_id = kept.chain_id
      WHERE kept.chain_id = $1 AND kept.block_number <= c.final_block
  )
