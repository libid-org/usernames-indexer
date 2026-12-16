-- Whether the session named $1, waiting on a lock, waits inside a
-- transaction it opened before the waiting statement: a statement run on its
-- own starts its transaction with it.
SELECT xact_start < query_start
FROM pg_stat_activity
WHERE application_name = $1 AND wait_event_type = 'Lock'
