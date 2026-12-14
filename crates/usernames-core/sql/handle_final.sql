
-- A final handle read: the binding's block is at or below its chain's final
-- block. A chain with no final block yet answers nothing.
 AND h.block <= (SELECT c.final_block FROM names.chains c WHERE c.chain_id = h.chain_id)
