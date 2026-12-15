-- Under the window's hold on the row.
UPDATE names.chains SET final_block = $2 WHERE chain_id = $1
