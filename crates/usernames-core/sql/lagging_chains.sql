-- The chains whose index has not reached their final block: a final read
-- withholds each of them, whether or not it holds a row. The caller narrows
-- the chain and orders.
SELECT c.chain_id FROM names.chains c WHERE NOT c.final_indexed
