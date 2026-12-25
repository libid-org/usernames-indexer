-- The campaign read's heavy keys on the first chain, loaded after plan_volume.sql in
-- the same transaction, in blocks above the volume's:
-- 0xca..ca sent 20000 coin forwards, one a block, to the volume's
--   addresses; it bound 0x..'campaign referrer', which 10000 paid binds
--   referred, every share forwarded; and it deposited and refunded once in
--   the round below.
-- 0xcb..cb bound 'campaign round' and claimed its round 0, which 3000
--   wallets deposited dust into, in the coin, and 500 of them refunded;
--   the claim settled 5000 referral shares the round held; the node also
--   holds 2000 tokens anyone could deposit.
-- 0xc5..c5 bound 'campaign payer' and forwarded 3000 coin payments to
--   0xcb..cb.
-- A read over one entry then has a long history, a claim deep in deposits
-- and refunds, a node deep in referrals, and one sender behind thousands of
-- payments to seek through.
INSERT INTO names.events
    (chain_id, block_number, log_index, tx_hash, block_time, kind, handle_node,
     token, sender, holder, amount)
SELECT pg_temp.chain(1), 100000 + i, 0, sha256(('campaign forward' || i)::bytea), 100000 + i,
       'forwarded', sha256(('node' || i % 1000)::bytea),
       decode(repeat('ee', 20), 'hex'), decode(repeat('ca', 20), 'hex'),
       substring(sha256(('address' || i % 1000)::bytea) FROM 1 FOR 20), 1
FROM generate_series(1, 20000) i;
INSERT INTO names.address_events
    (chain_id, address, block_number, log_index, block_time, roles)
SELECT pg_temp.chain(1), decode(repeat('ca', 20), 'hex'), 100000 + i, 0, 100000 + i,
       ARRAY['sender']
FROM generate_series(1, 20000) i;
-- The round: 0xca..ca first, then 3000 depositors in the coin, 2000 dust
-- tokens, 500 refunds, 0xca..ca's refund among them, and the claim.
INSERT INTO names.events
    (chain_id, block_number, log_index, tx_hash, block_time, kind, handle_node,
     token, sender, round, amount, refundable_at, source_fee)
SELECT pg_temp.chain(1), 130000 + i, 0, sha256(('campaign deposit' || i)::bytea), 130000 + i,
       'deposited', sha256('campaign round'::bytea),
       CASE WHEN i <= 3000 THEN decode(repeat('ee', 20), 'hex')
            ELSE substring(sha256(('dust' || i)::bytea) FROM 1 FOR 20) END,
       CASE i WHEN 0 THEN decode(repeat('ca', 20), 'hex')
              ELSE substring(sha256(('depositor' || i % 3000)::bytea) FROM 1 FOR 20) END,
       0, 2, 130000 + i, 0
FROM generate_series(0, 5000) i;
INSERT INTO names.events
    (chain_id, block_number, log_index, tx_hash, block_time, kind, handle_node,
     token, sender, recipient, round, released)
SELECT pg_temp.chain(1), 136000 + i, 0, sha256(('campaign refund' || i)::bytea), 136000 + i,
       'refunded', sha256('campaign round'::bytea), decode(repeat('ee', 20), 'hex'),
       sender, sender, 0, 1
FROM generate_series(0, 500) i,
     LATERAL (SELECT CASE i WHEN 0 THEN decode(repeat('ca', 20), 'hex')
                     ELSE substring(sha256(('depositor' || i)::bytea) FROM 1 FOR 20)
                     END AS sender) s;
INSERT INTO names.events
    (chain_id, block_number, log_index, tx_hash, block_time, kind, handle_node,
     platform_id, holder, id_node)
VALUES (pg_temp.chain(1), 139999, 0, sha256('campaign round bind'::bytea), 139999, 'identity_bound',
        sha256('campaign round'::bytea), decode(repeat('01', 32), 'hex'),
        decode(repeat('cb', 20), 'hex'), sha256('campaign round id'::bytea));
INSERT INTO names.events
    (chain_id, block_number, log_index, tx_hash, block_time, kind, handle_node,
     token, claimer, recipient, round, released)
VALUES (pg_temp.chain(1), 140000, 0, sha256('campaign claim'::bytea), 140000, 'claimed',
        sha256('campaign round'::bytea), decode(repeat('ee', 20), 'hex'),
        decode(repeat('cb', 20), 'hex'), decode(repeat('cb', 20), 'hex'), 0, 5500);
INSERT INTO names.address_events
    (chain_id, address, block_number, log_index, block_time, roles)
VALUES (pg_temp.chain(1), decode(repeat('ca', 20), 'hex'), 130000, 0, 130000, ARRAY['sender']),
       (pg_temp.chain(1), decode(repeat('ca', 20), 'hex'), 136000, 0, 136000,
        ARRAY['sender', 'recipient']),
       (pg_temp.chain(1), decode(repeat('ca', 20), 'hex'), 140000, 0, 140000, ARRAY['sender']),
       (pg_temp.chain(1), decode(repeat('cb', 20), 'hex'), 139999, 0, 139999, ARRAY['holder']),
       (pg_temp.chain(1), decode(repeat('cb', 20), 'hex'), 140000, 0, 140000,
        ARRAY['claimer', 'recipient']);
-- 0xca..ca's bind, and the 10000 referrals of its node.
INSERT INTO names.events
    (chain_id, block_number, log_index, tx_hash, block_time, kind, handle_node,
     platform_id, holder, id_node)
VALUES (pg_temp.chain(1), 99999, 0, sha256('campaign bind'::bytea), 99999, 'identity_bound',
        sha256('campaign referrer'::bytea), decode(repeat('01', 32), 'hex'),
        decode(repeat('ca', 20), 'hex'), sha256('campaign id'::bytea));
INSERT INTO names.address_events
    (chain_id, address, block_number, log_index, block_time, roles)
VALUES (pg_temp.chain(1), decode(repeat('ca', 20), 'hex'), 99999, 0, 99999, ARRAY['holder']);
INSERT INTO names.referrals
    (chain_id, block_number, log_index, block_time, referrer_node, binder,
     platform_id, handle_node, fee, share, outcome, delivery, token, round)
SELECT pg_temp.chain(1), 150000 + i, 3, 150000 + i, sha256('campaign referrer'::bytea),
       substring(sha256(('campaign binder' || i)::bytea) FROM 1 FOR 20),
       decode(repeat('01', 32), 'hex'), sha256(('campaign bound' || i)::bytea),
       10000, 3000, 'paid', 'forwarded', decode(repeat('ee', 20), 'hex'), NULL
FROM generate_series(1, 10000) i;
-- The shares the round held, which the claim settled.
INSERT INTO names.referrals
    (chain_id, block_number, log_index, block_time, referrer_node, binder,
     platform_id, handle_node, fee, share, outcome, delivery, token, round)
SELECT pg_temp.chain(1), 130000 + i, 3, 130000 + i, sha256('campaign round'::bytea),
       substring(sha256(('campaign held binder' || i)::bytea) FROM 1 FOR 20),
       decode(repeat('01', 32), 'hex'), sha256(('campaign held bound' || i)::bytea),
       10000, 3000, 'paid', 'claimed', decode(repeat('ee', 20), 'hex'), 0
FROM generate_series(1, 5000) i;
-- 0xc5..c5's bind, and its 3000 forwards to 0xcb..cb.
INSERT INTO names.events
    (chain_id, block_number, log_index, tx_hash, block_time, kind, handle_node,
     platform_id, holder, id_node)
VALUES (pg_temp.chain(1), 99998, 0, sha256('campaign payer bind'::bytea), 99998, 'identity_bound',
        sha256('campaign payer'::bytea), decode(repeat('01', 32), 'hex'),
        decode(repeat('c5', 20), 'hex'), sha256('campaign payer id'::bytea));
INSERT INTO names.events
    (chain_id, block_number, log_index, tx_hash, block_time, kind, handle_node,
     token, sender, holder, amount)
SELECT pg_temp.chain(1), 160000 + i, 0, sha256(('campaign paid' || i)::bytea), 160000 + i,
       'forwarded', sha256('campaign round'::bytea), decode(repeat('ee', 20), 'hex'),
       decode(repeat('c5', 20), 'hex'), decode(repeat('cb', 20), 'hex'), 1
FROM generate_series(1, 3000) i;
INSERT INTO names.address_events
    (chain_id, address, block_number, log_index, block_time, roles)
SELECT pg_temp.chain(1), decode(repeat('c5', 20), 'hex'), 99998, 0, 99998, ARRAY['holder']
UNION ALL
SELECT pg_temp.chain(1), a.address, 160000 + i, 0, 160000 + i, a.roles
FROM generate_series(1, 3000) i,
     (VALUES (decode(repeat('c5', 20), 'hex'), ARRAY['sender']),
             (decode(repeat('cb', 20), 'hex'), ARRAY['holder'])) a (address, roles);
ANALYZE names.events, names.address_events, names.referrals;
