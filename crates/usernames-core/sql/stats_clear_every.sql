-- Every chain's rollups and the users across every chain, in one
-- statement. The chains left fold their journals into them again after it
-- (stats_refolds.sql).
WITH counts AS (DELETE FROM names.stats_counts),
     totals AS (DELETE FROM names.stats_totals),
     wallet_days AS (DELETE FROM names.stats_wallet_days),
     firsts AS (DELETE FROM names.stats_firsts)
SELECT 1
