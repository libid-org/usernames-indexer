-- A deep prefix group for the search plans, loaded after plan_volume.sql in
-- the same transaction: 20000 live handles on the first chain that start with
-- 'deep', 'deep1' to 'deep20000', each held by its own wallet on the probes'
-- platform, as anybody can bind them. A page 15000 hits into the group then
-- shows what a deep page reads.
INSERT INTO names.handles
    (chain_id, handle_node, platform_id, owner,
     observed_at, ceremony_version, id_node, handle, block)
SELECT pg_temp.chain(1), sha256(('deep' || i)::bytea), decode(repeat('01', 32), 'hex'),
       substring(sha256(('deep owner' || i)::bytea) FROM 1 FOR 20),
       1, 1, sha256(('deep id' || i)::bytea), 'deep' || i, i
FROM generate_series(1, 20000) i;
ANALYZE names.handles;
