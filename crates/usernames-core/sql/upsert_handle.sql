-- A bind. The handle's text comes along when a reveal already disclosed it;
-- once set it stays, as handle_nodes keeps it.
INSERT INTO names.handles
    (chain_id, handle_node, platform_id, owner,
     observed_at, ceremony_version, id_node, handle, block)
VALUES ($1, $2, $3, $4, $5, $6, $7,
        (SELECT v.handle FROM names.handle_nodes v
         WHERE v.chain_id = $1 AND v.handle_node = $2), $8)
ON CONFLICT (chain_id, handle_node) DO UPDATE SET
    owner = EXCLUDED.owner,
    observed_at = EXCLUDED.observed_at,
    ceremony_version = EXCLUDED.ceremony_version,
    id_node = EXCLUDED.id_node,
    block = EXCLUDED.block,
    handle = COALESCE(names.handles.handle, EXCLUDED.handle)
