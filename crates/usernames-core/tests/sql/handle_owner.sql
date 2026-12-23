-- Who holds the handle $2 on chain $1.
SELECT owner FROM names.handles WHERE chain_id = $1 AND handle_node = $2
