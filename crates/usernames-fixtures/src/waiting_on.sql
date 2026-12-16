-- Whether a session named $1 in this database waits on a lock a session
-- named $2 holds, directly or behind sessions that wait on it themselves:
-- a parallel suite's statement can queue for the same lock first.
WITH RECURSIVE blocked (pid, depth) AS (
    SELECT waiting.pid, 0
    FROM pg_stat_activity AS waiting
    WHERE waiting.wait_event_type = 'Lock'
      AND waiting.datname = current_database()
      AND waiting.application_name = $1
    UNION
    SELECT blocking.pid, blocked.depth + 1
    FROM blocked
    CROSS JOIN LATERAL unnest(pg_blocking_pids(blocked.pid)) AS blocking (pid)
    WHERE blocked.depth < 8
)
SELECT EXISTS (
    SELECT 1
    FROM blocked
    JOIN pg_stat_activity AS blocker ON blocker.pid = blocked.pid
    WHERE blocked.depth > 0
      AND blocker.application_name = $2
)
