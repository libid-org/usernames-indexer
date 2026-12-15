-- Fees v0.17.1 folded on the fixture's chain: two paid to its referral
-- splitter, one to another receiver, and the three together under no key.
INSERT INTO names.stats_counts (chain_id, measure, day, key, count, amount, wallets, new_wallets) VALUES
    (31390, 'fees', 1699920000, '\x5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b', 2, 3000, 0, 0),
    (31390, 'fees', 1699920000, '\x7777777777777777777777777777777777777777', 1, 500, 0, 0),
    (31390, 'fees', 1699920000, '\x', 3, 3500, 0, 0);
INSERT INTO names.stats_totals (chain_id, measure, key, count, amount, wallets) VALUES
    (31390, 'fees', '\x5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b', 2, 3000, 0),
    (31390, 'fees', '\x7777777777777777777777777777777777777777', 1, 500, 0),
    (31390, 'fees', '\x', 3, 3500, 0);
