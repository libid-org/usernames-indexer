-- How many of chain $1's rows of `{table}` differ in any byte from
-- undo_snapshot.sql's. The users across every chain are left out.
WITH now AS (
    SELECT now::text AS row
    FROM names.{table} AS now
    WHERE now.chain_id = $1
      AND to_jsonb(now) ->> 'measure' IS DISTINCT FROM 'all_chains_users'
), snapshot AS (
    SELECT snapshot::text AS row
    FROM before_{table} AS snapshot
    WHERE to_jsonb(snapshot) ->> 'measure' IS DISTINCT FROM 'all_chains_users'
), differing AS (
    (SELECT row FROM now EXCEPT ALL SELECT row FROM snapshot)
    UNION ALL
    (SELECT row FROM snapshot EXCEPT ALL SELECT row FROM now)
)
SELECT count(*) FROM differing
