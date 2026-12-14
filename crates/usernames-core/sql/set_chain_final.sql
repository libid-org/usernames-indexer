UPDATE names.chains SET final_block = $3 WHERE chain_id = $1 AND writer = $2
