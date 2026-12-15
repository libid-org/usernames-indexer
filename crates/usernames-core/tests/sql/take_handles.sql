-- Chain $1's handles, removed, with what upsert_handle.sql binds to add each
-- back.
DELETE FROM names.handles
WHERE chain_id = $1
RETURNING handle_node, platform_id, owner, observed_at, ceremony_version, id_node
