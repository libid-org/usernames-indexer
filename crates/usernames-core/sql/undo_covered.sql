-- How many undo rows chain $1 holds above block $2, when its recorded windows
-- run from the block after $2 to its cursor without a gap; else no row, and a
-- rollback to $2 rebuilds the chain from its journal. An undo row alone says
-- nothing: a window whose own record is pruned can leave some.
SELECT (SELECT count(*) FROM names.undo WHERE chain_id = $1 AND through > $2)
FROM (
    SELECT through, from_block = 1 + lag(through, 1, $2) OVER (ORDER BY through) AS follows
    FROM names.undo_windows
    WHERE chain_id = $1 AND through > $2
) above
HAVING bool_and(follows)
   AND max(through) = (SELECT cursor FROM names.chains WHERE chain_id = $1)
