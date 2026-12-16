-- `is_final`: the row's chain has indexed through its final block
-- (`final_indexed`) and the row's block is at or below it, in the same
-- snapshot as the row; false while the chain has no final block.
SELECT h.chain_id, h.platform_id, h.owner, h.observed_at,
       h.ceremony_version, h.id_node, v.handle, h.block,
       COALESCE((SELECT c.final_indexed AND h.block <= c.final_block
                 FROM names.chains c WHERE c.chain_id = h.chain_id),
                false) AS is_final
FROM names.handles h
LEFT JOIN names.handle_nodes v
  ON v.chain_id = h.chain_id AND v.handle_node = h.handle_node
