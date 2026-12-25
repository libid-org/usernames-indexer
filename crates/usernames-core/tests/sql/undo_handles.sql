-- The handle nodes the undo of `names.handles` names, as it writes them.
SELECT DISTINCT key ->> 'handle_node'
FROM names.undo
WHERE tbl = 'names.handles'::regclass
