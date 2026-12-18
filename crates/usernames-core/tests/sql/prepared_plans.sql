-- How a statement prepared on this connection was planned: its runs on the
-- generic plan and on plans of their own.
SELECT generic_plans, custom_plans FROM pg_prepared_statements WHERE statement = $1
