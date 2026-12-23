-- The tables of the names schema, by name.
SELECT quote_ident(table_name::text)
FROM information_schema.tables
WHERE table_schema = 'names'
ORDER BY table_name
