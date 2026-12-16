-- Chain $1's journal rows after position ($3, $4) through ($5, $6), in
-- journal order: a page of a journal the rollups do not hold yet, for
-- stats_fold_facts.sql to read.
WITH fresh AS MATERIALIZED (
    SELECT *
    FROM names.events
    WHERE chain_id = $1
      -- Postgres estimates a row comparison by its first column alone;
      -- the plain range sizes the page, so claims seek their binds.
      AND block_number BETWEEN $3 AND $5
      AND (block_number, log_index) > ($3, $4)
      AND (block_number, log_index) <= ($5, $6)
)
