-- Chain $1's recorded windows, oldest first, and the rows each recorded.
SELECT w.from_block, w.through,
       (SELECT count(*) FROM names.undo u
        WHERE u.chain_id = w.chain_id AND u.through = w.through)
FROM names.undo_windows w
WHERE w.chain_id = $1
ORDER BY w.through
