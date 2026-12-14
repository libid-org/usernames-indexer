-- Mirrors the contract: the owner clears; the observed-at watermark, the id
-- back-pointer and the ceremony version stay. The contract never stored the
-- version; this row keeps which one proved the binding. `block` moves to the
-- retirement, which changed the holder.
UPDATE names.handles SET owner = NULL, block = $3
WHERE chain_id = $1 AND handle_node = $2
