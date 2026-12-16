-- Move chain $1's cursor to block $2, as a fold's commit does.
UPDATE names.chains SET cursor = $2 WHERE chain_id = $1
