-- Bound handles on a chain whose copy of the text differs from the text
-- their node disclosed: none, while both writers set it.
SELECT count(*)
FROM names.handle_nodes v
JOIN names.handles h
  ON h.chain_id = v.chain_id AND h.handle_node = v.handle_node
WHERE v.chain_id = $1 AND v.handle IS NOT NULL
  AND h.handle IS DISTINCT FROM v.handle
