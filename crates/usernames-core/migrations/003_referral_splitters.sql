-- Every referral splitter a chain's indexer reads, from the block its logs
-- count: a replaced splitter's history stays, and the newest one started at
-- or before a block names the bind fee there. `chains.referral_splitter` is
-- the one the last protocol read named.
CREATE TABLE names.splitters (
    chain_id   BIGINT NOT NULL REFERENCES names.chains ON DELETE CASCADE,
    address    BYTEA  NOT NULL,
    from_block BIGINT NOT NULL CHECK (from_block >= 0),
    PRIMARY KEY (chain_id, address)
);
-- A database indexed with one configured splitter lists it from block 0, as
-- `REFERRAL_SPLITTER_ADDRESS` reads, so the indexer keeps the chain.
INSERT INTO names.splitters (chain_id, address, from_block)
SELECT chain_id, referral_splitter, 0
FROM names.chains
WHERE referral_splitter IS NOT NULL;

-- `splitter_fees`: the fees paid to a referral splitter of the chain from its
-- start, per splitter.
ALTER DOMAIN names.stats_measure DROP CONSTRAINT stats_measure_check;
ALTER DOMAIN names.stats_measure ADD CONSTRAINT stats_measure_check CHECK (VALUE IN (
    'users', 'all_chains_users', 'links', 'fees', 'splitter_fees',
    'deposited', 'forwarded', 'claimed', 'refunded', 'onboarding',
    'shared_forwarded', 'shared_escrowed'
));
-- The fees already folded for each listed splitter: from block 0, every fee
-- it was paid, as a fold from its start counts them.
INSERT INTO names.stats_counts (chain_id, measure, day, key, count, amount, wallets, new_wallets)
SELECT c.chain_id, 'splitter_fees', c.day, c.key, c.count, c.amount, c.wallets, c.new_wallets
FROM names.stats_counts c
JOIN names.splitters s ON s.chain_id = c.chain_id AND s.address = c.key
WHERE c.measure = 'fees';
INSERT INTO names.stats_totals (chain_id, measure, key, count, amount, wallets)
SELECT t.chain_id, 'splitter_fees', t.key, t.count, t.amount, t.wallets
FROM names.stats_totals t
JOIN names.splitters s ON s.chain_id = t.chain_id AND s.address = t.key
WHERE t.measure = 'fees';
