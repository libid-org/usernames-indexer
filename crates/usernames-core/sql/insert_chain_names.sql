INSERT INTO names.chain_names (name, chain_id)
SELECT name, $2
FROM unnest($1::text[]) AS n(name)
