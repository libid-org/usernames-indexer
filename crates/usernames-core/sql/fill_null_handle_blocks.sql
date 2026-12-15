-- Chain $1's handles a 0.17 writer added after migration 002, with no block:
-- each takes the block of the last bind or retirement at its node, as 002's
-- backfill sets it.
UPDATE names.handles AS handle
SET block = (SELECT max(event.block_number)
             FROM names.events AS event
             WHERE event.handle_node = handle.handle_node
               AND event.chain_id = $1
               AND event.kind IN ('identity_bound', 'handle_retired'))
WHERE handle.chain_id = $1
  AND handle.block IS NULL
