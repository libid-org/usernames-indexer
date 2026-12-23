-- Chain $1's rows of `{table}` with its undo applied, read only: each row the
-- undo names gives way to its first image, and one without an image goes.
-- How many rows then differ from undo_snapshot.sql's in any byte, and how
-- many the undo names. The users across every chain are left out.
WITH undone AS (
    SELECT DISTINCT ON (key) key, before
    FROM names.undo
    WHERE chain_id = $1 AND tbl = 'names.{table}'::regclass
    ORDER BY key, seq
), restored AS (
    SELECT image::text AS row
    FROM undone, jsonb_populate_record(NULL::names.{table}, before) AS image
    WHERE before IS NOT NULL
    UNION ALL
    SELECT now::text
    FROM names.{table} AS now
    WHERE now.chain_id = $1
      AND to_jsonb(now) ->> 'measure' IS DISTINCT FROM 'all_chains_users'
      AND NOT EXISTS (SELECT 1 FROM undone WHERE to_jsonb(now) @> key)
), snapshot AS (
    SELECT snapshot::text AS row
    FROM before_{table} AS snapshot
    WHERE to_jsonb(snapshot) ->> 'measure' IS DISTINCT FROM 'all_chains_users'
), differing AS (
    (SELECT row FROM restored EXCEPT ALL SELECT row FROM snapshot)
    UNION ALL
    (SELECT row FROM snapshot EXCEPT ALL SELECT row FROM restored)
)
SELECT (SELECT count(*) FROM differing), (SELECT count(*) FROM undone)
