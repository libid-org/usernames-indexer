-- Whether this database holds sqlx's record of applied migrations.
SELECT to_regclass('_sqlx_migrations') IS NOT NULL
