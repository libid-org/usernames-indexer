-- A chain's protocol values as a later release may have stored them.
UPDATE names.chains SET protocol_block = $2, platforms = $3::jsonb WHERE chain_id = $1
