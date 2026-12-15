-- Added in place to a database 001 built: the final block of each chain, the
-- kept block hashes a reorg is found by, and each handle's block for final
-- reads. One transaction, as sqlx runs every migration. From here on a
-- change to the tables is the next migration, not an edit to 001, whose
-- opening comment predates that and whose bytes no longer change.

-- The newest block the chain's `FINALITY` rule calls final, as of the last
-- cycle: readers that must not move on a reorg stop here.
ALTER TABLE names.chains
    ADD COLUMN final_block BIGINT CHECK (final_block >= 0);

-- The hash of the last block of each committed window, down to the newest at
-- or below the chain's final block: what a cycle compares with the chain to
-- see a reorg, and walks back to find where it forked. Empty after this
-- migration: the indexer's first cycle keeps the hash of the cursor block,
-- or of the final block when that is lower, before any window.
CREATE TABLE names.blocks (
    chain_id     BIGINT NOT NULL,
    block_number BIGINT NOT NULL CHECK (block_number >= 0),
    block_hash   BYTEA  NOT NULL,
    PRIMARY KEY (chain_id, block_number)
);

-- The block of the last bind or retirement at this node, a re-proof by the
-- same holder included, so a final read serves no owner a reorg can still
-- move. Filled from the journal, as upsert_handle.sql and retire_handle.sql
-- write it. NULL on a row a 0.17 writer, which knows no block, added after
-- this migration, and never final; an earlier block on one it rebound or
-- retired. The indexer fills its own chain's at start
-- (fill_null_handle_blocks.sql, fill_handle_blocks.sql).
ALTER TABLE names.handles
    ADD COLUMN block BIGINT CHECK (block >= 0);

UPDATE names.handles AS handle
SET block = last.block
FROM (
    SELECT chain_id, handle_node, max(block_number) AS block
    FROM names.events
    WHERE kind IN ('identity_bound', 'handle_retired')
    GROUP BY chain_id, handle_node
) AS last
WHERE handle.chain_id = last.chain_id
  AND handle.handle_node = last.handle_node;

-- The rows the indexer's start fills, empty once every writer knows blocks.
CREATE INDEX handles_null_block_idx
    ON names.handles (chain_id, handle_node)
    WHERE block IS NULL;
