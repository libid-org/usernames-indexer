-- The fold rule (`STATS_RULE`) a chain's stats rollups hold its journal by.
-- A start whose build folds by another clears the chain's rollups and folds
-- its journal again, page by page, under its writer lease, with no replay.
-- 0 is older than every build that reads it: each chain folds again at its
-- next start.
ALTER TABLE names.chains
    ADD COLUMN stats_rule INTEGER NOT NULL DEFAULT 0;
