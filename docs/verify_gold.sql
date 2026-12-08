SHOW CATALOGS;
SHOW SCHEMAS FROM dwh;
SHOW TABLES FROM dwh.gold;
SELECT * FROM dwh.gold.fact_orders LIMIT 10;
SELECT * FROM dwh.gold.agg_payment_performance LIMIT 10;
SELECT * FROM dwh.gold.agg_reconciliation_issues LIMIT 10;
SELECT * FROM dwh.gold.agg_dq_governance LIMIT 10;
