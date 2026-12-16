-- Under the window's hold on the row. A write never lowers the final block,
-- as in set_chain_final.sql.
UPDATE names.chains SET final_block = GREATEST(final_block, $2)
WHERE chain_id = $1
