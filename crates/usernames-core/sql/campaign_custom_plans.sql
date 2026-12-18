-- Plans each later statement of the transaction for the values it binds.
-- sqlx keeps a statement prepared on its connection, and from its sixth run
-- Postgres may reuse one generic plan, which cannot tell a batch's wallets
-- from the rest of the volume and reads several times the pages.
SELECT set_config('plan_cache_mode', 'force_custom_plan', true)
