-- 996 of the 1000 addresses plan_volume.sql spreads its rows over, in order.
SELECT substring(sha256(('address' || i)::bytea) FROM 1 FOR 20)
FROM generate_series(0, 995) i
ORDER BY i
