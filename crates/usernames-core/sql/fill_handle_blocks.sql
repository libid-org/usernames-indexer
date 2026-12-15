-- Every handle of chain $1 whose block differs from the last bind or
-- retirement at its node, as 002's backfill sets it: a 0.17 writer's rebind
-- or retirement after 002 kept the row's earlier block.
UPDATE names.handles AS handle
SET block = last.block
FROM (
    SELECT handle_node, max(block_number) AS block
    FROM names.events
    WHERE chain_id = $1
      AND kind IN ('identity_bound', 'handle_retired')
    GROUP BY handle_node
) AS last
WHERE handle.chain_id = $1
  AND handle.handle_node = last.handle_node
  AND handle.block IS DISTINCT FROM last.block
