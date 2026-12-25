-- Chain {chain}'s rows of `{table}` as they are now, for undo_differing.sql.
CREATE TEMPORARY TABLE before_{table} AS
SELECT * FROM names.{table} WHERE chain_id = {chain}
