-- Every referral splitter each chain lists: the fees paid to one from its
-- start are collected whether the deployment lists it or not.
SELECT chain_id, address
FROM names.splitters
ORDER BY chain_id, from_block
