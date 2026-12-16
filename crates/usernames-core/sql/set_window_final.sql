-- Under the window's hold on the row. While the process runs the final block
-- only rises, as in set_chain_final.sql.
UPDATE names.chains SET final_block = GREATEST(final_block, $2)
WHERE chain_id = $1
