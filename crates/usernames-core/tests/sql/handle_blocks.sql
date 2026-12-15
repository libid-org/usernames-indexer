-- Each handle of chain $1 with its block, in node order.
SELECT handle_node, block
FROM names.handles
WHERE chain_id = $1
ORDER BY handle_node
