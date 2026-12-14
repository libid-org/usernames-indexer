-- The rollups of chain 990250 on days 100, 101 and 102, and one row of
-- chain 990251: every key together (''), the coin (ee…), listed token 11…,
-- unlisted token 33…, listed fee receiver fe…, unlisted receiver fd…, and
-- a link platform. Each row's count tells it apart.
INSERT INTO names.stats_counts
    (chain_id, measure, day, key, count, amount, wallets, new_wallets)
SELECT chain_id, measure::names.stats_measure, day * 86400,
       decode(key, 'hex'), count, 0, 1, 1
FROM (VALUES
    (990250, 'users', 100, '', 1),
    (990250, 'users', 101, '', 2),
    (990250, 'users', 102, '', 3),
    (990250, 'links', 100, repeat('01', 32), 4),
    (990250, 'fees', 100, '', 5),
    (990250, 'fees', 100, repeat('fe', 20), 6),
    (990250, 'fees', 100, repeat('fd', 20), 7),
    (990250, 'deposited', 100, '', 8),
    (990250, 'deposited', 101, '', 9),
    (990250, 'deposited', 100, repeat('ee', 20), 10),
    (990250, 'deposited', 100, repeat('11', 20), 11),
    (990250, 'deposited', 101, repeat('11', 20), 12),
    (990250, 'deposited', 100, repeat('33', 20), 13),
    (990250, 'claimed', 101, repeat('11', 20), 14),
    (990251, 'deposited', 100, repeat('11', 20), 15)
) AS r (chain_id, measure, day, key, count)
