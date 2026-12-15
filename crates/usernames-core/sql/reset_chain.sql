-- A replay from the deployment block: the chain row starts over under a new
-- writer, the version and contracts now written, the deployment block it
-- carries, and the fold rule its windows fold by.
INSERT INTO names.chains (chain_id, writer, indexer_version, contract, escrow, deploy_block,
                          referral_splitter, stats_rule)
VALUES ($1, nextval('names.chain_writers'), $2, $3, $4, $5, $6, $7)
RETURNING writer
