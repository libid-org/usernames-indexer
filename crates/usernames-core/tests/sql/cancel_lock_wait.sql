-- Cancel the statement of each session named $1 in this database that
-- waits on a lock a session named $2 holds, directly or behind sessions
-- that wait on it themselves; whether there was one.
WITH RECURSIVE blocked (waiting, pid, depth) AS (
    SELECT waiting.pid, waiting.pid, 0
    FROM pg_stat_activity AS waiting
    WHERE waiting.wait_event_type = 'Lock'
      AND waiting.datname = current_database()
      AND waiting.application_name = $1
    UNION
    SELECT blocked.waiting, blocking.pid, blocked.depth + 1
    FROM blocked
    CROSS JOIN LATERAL unnest(pg_blocking_pids(blocked.pid)) AS blocking (pid)
    WHERE blocked.depth < 8
)
SELECT coalesce(bool_or(pg_cancel_backend(waiting)), false)
FROM (
    SELECT DISTINCT blocked.waiting
    FROM blocked
    JOIN pg_stat_activity AS blocker ON blocker.pid = blocked.pid
    WHERE blocked.depth > 0
      AND blocker.application_name = $2
) AS found
