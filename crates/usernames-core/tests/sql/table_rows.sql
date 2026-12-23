-- Every row of one names table, each as its columns by name, so a column added
-- by a later migration compares equal to the same column in a fresh table. The
-- time a chain last reported is left out: it is the clock's; so is its fold
-- rule check, which a migrated chain passes at its next start (stats_rules.sql
-- reads it), and which writer records undo. `{table}` is a name
-- names_tables.sql read from the catalog.
SELECT (to_jsonb(row) - 'reported_at' - 'valid_until' - 'stats_rule'
        - 'stats_writer' - 'undo_writer')::text
FROM names.{table} AS row
ORDER BY 1
