-- A journal row an earlier build wrote on chain $1: the chain's row at
-- (block $2, log 0) again at block $3, at that block's time.
INSERT INTO names.events
SELECT (jsonb_populate_record(e, jsonb_build_object(
           'block_number', $3::bigint,
           'block_time', 1700000000 + $3::bigint))).*
FROM names.events e
WHERE e.chain_id = $1 AND e.block_number = $2 AND e.log_index = 0
