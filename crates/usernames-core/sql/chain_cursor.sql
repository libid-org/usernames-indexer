-- One chain's last indexed block: every answer read beside it in the same
-- snapshot is exact at that block. NULL until the first window commits.
SELECT cursor FROM names.chains WHERE chain_id = $1
