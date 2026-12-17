-- Chain $1, written by writer $2, stopped by a reorg below its final block:
-- its version cleared, so the next start's prepare replays it alone, the
-- stop recorded as its window error, and its report expired, so its routes
-- answer stale until the replay catches up. Its final block goes with it:
-- the replaced fork's is final no longer.
UPDATE names.chains SET indexer_version = NULL, window_error = $3, valid_until = NULL,
                        final_block = NULL
WHERE chain_id = $1 AND writer = $2
