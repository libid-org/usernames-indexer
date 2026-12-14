) k
JOIN names.handles h
  ON h.chain_id = k.chain_id AND h.handle_node = k.handle_node
LEFT JOIN names.published p
  ON p.chain_id = h.chain_id AND p.owner = h.owner
     AND p.platform_id = h.platform_id AND p.handle_node = h.handle_node
ORDER BY k.grp, k.o, k.handle, k.chain_id, k.handle_node
