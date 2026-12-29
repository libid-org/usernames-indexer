-- Of the log positions in blocks $2 at indexes $3, pairwise, the ones chain
-- $1's journal holds no event at. One seek of the key for each: a join could
-- read the chain's whole journal.
SELECT asked.block_number, asked.log_index
FROM unnest($2::bigint[], $3::bigint[]) AS asked (block_number, log_index)
WHERE (
    SELECT true FROM names.events e
    WHERE e.chain_id = $1
      AND e.block_number = asked.block_number
      AND e.log_index = asked.log_index
) IS NULL
