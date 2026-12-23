-- A replay from the deployment block: the chain row starts over under a new
-- writer, the version and contracts now written, the deployment block it
-- carries, and fold rule $7, which its windows fold by.
INSERT INTO names.chains (chain_id, writer, indexer_version, contract, escrow, deploy_block,
                          referral_splitter, stats_rule, stats_writer, undo_writer)
SELECT $1, next.writer, $2, $3, $4, $5, $6, $7, next.writer, next.writer
FROM (SELECT nextval('names.chain_writers') AS writer) next
RETURNING writer
