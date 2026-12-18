-- 16000 wallets outside every batch the campaign plans name, on the first
-- chain and inside the period those plans read, each in a block of its own
-- above plan_campaign.sql's: it bound three handles, published one and
-- claimed one round. Their 48000 binds and 16000 claims are ten and sixteen
-- times the batch's own, so a batch statement that reads a whole kind
-- instead of its wallets' histories reads them all, as it would on a chain
-- where most wallets are in no campaign. The planner seeks the histories
-- from about 8000 such wallets; this is twice that. Loaded after
-- plan_campaign.sql in the same transaction.
INSERT INTO names.events
    (chain_id, block_number, log_index, tx_hash, block_time, kind, handle_node,
     platform_id, holder, id_node)
SELECT pg_temp.chain(1), 170000 + i % 16000, i / 16000, sha256(('other bind' || i)::bytea),
       170000 + i % 16000, 'identity_bound', sha256(('other node' || i)::bytea),
       sha256(('platform' || i % 3)::bytea),
       substring(sha256(('other wallet' || i % 16000)::bytea) FROM 1 FOR 20),
       sha256(('other id' || i)::bytea)
FROM generate_series(0, 47999) i;
INSERT INTO names.events
    (chain_id, block_number, log_index, tx_hash, block_time, kind, handle_node,
     platform_id, holder)
SELECT pg_temp.chain(1), 170000 + i, 3, sha256(('other bind' || i)::bytea), 170000 + i,
       'handle_published', sha256(('other node' || i)::bytea),
       sha256(('platform' || i % 3)::bytea),
       substring(sha256(('other wallet' || i)::bytea) FROM 1 FOR 20)
FROM generate_series(0, 15999) i;
INSERT INTO names.events
    (chain_id, block_number, log_index, tx_hash, block_time, kind, handle_node,
     token, claimer, recipient, round, released)
SELECT pg_temp.chain(1), 170000 + i, 4, sha256(('other claim' || i)::bytea), 170000 + i,
       'claimed', sha256(('other node' || i)::bytea), decode(repeat('ee', 20), 'hex'),
       substring(sha256(('other wallet' || i)::bytea) FROM 1 FOR 20),
       substring(sha256(('other wallet' || i)::bytea) FROM 1 FOR 20), 0, 1
FROM generate_series(0, 15999) i;
INSERT INTO names.address_events
    (chain_id, address, block_number, log_index, block_time, roles)
SELECT pg_temp.chain(1), substring(sha256(('other wallet' || i)::bytea) FROM 1 FOR 20),
       170000 + i, r.log_index, 170000 + i, r.roles
FROM generate_series(0, 15999) i,
     (VALUES (0, ARRAY['holder']), (1, ARRAY['holder']), (2, ARRAY['holder']),
             (3, ARRAY['holder']), (4, ARRAY['claimer', 'recipient'])) r (log_index, roles);
-- Analyzed whole, so every run plans from the same statistics instead of a
-- random sample of these tables' rows.
SET LOCAL default_statistics_target = 1000;
ANALYZE names.events, names.address_events;
SET LOCAL default_statistics_target TO DEFAULT;
