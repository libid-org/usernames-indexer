-- Every row of one names table, each as its columns by name without those
-- $1 lists, so a column added by a later migration compares equal to the
-- same column in a fresh table. `{table}` is a name names_tables.sql read
-- from the catalog.
SELECT (to_jsonb(row) - $1::text[])::text
FROM names.{table} AS row
ORDER BY 1
