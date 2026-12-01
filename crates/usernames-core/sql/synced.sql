-- Each chain an indexer has committed a first window on, with how far it
-- got.
SELECT chain_id, cursor FROM names.chains WHERE cursor IS NOT NULL
