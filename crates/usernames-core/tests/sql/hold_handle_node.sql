-- Chain $1's row for handle node $2, locked: a rollback keeps a node whose
-- reveal remains, and its replay writes the row again, waiting here.
SELECT true FROM names.handle_nodes
WHERE chain_id = $1 AND handle_node = $2
FOR UPDATE
