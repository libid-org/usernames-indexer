-- Holds the session for $1 seconds: a statement that runs as long as asked.
SELECT pg_sleep($1)
