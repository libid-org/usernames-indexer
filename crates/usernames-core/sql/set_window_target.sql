-- Under the window's hold on the row: the target and its report, as in
-- set_chain_target.sql.
UPDATE names.chains SET
    target      = $2,
    reported_at = EXTRACT(EPOCH FROM now())::bigint,
    valid_until = EXTRACT(EPOCH FROM now())::bigint + $3
WHERE chain_id = $1
