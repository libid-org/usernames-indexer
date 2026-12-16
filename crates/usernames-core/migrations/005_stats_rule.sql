-- The fold rule (`STATS_RULE`) a chain's stats rollups hold its journal by,
-- and the writer generation that last checked it. A start of a build that
-- reads them refolds the chain's journal, under its writer lease and with no
-- replay, unless the rule is its own and no other build claimed the chain
-- since: a build without these columns claims a chain by moving `writer`
-- alone, and folds by its own rule. The defaults are what such a build
-- leaves, so every chain folds again at its next start.
ALTER TABLE names.chains
    ADD COLUMN stats_rule INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN stats_writer BIGINT;
