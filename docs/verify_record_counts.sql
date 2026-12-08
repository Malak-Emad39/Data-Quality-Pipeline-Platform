-- Run in PostgreSQL (Adminer or psql)
SELECT COUNT(*) AS postgres_orders_count FROM orders;

-- Run in Trino CLI after the Airflow DAG completes.
SELECT COUNT(*) AS gold_fact_orders_count
FROM dwh.gold.fact_orders;

-- Payments are modeled into dim_payment and fact_orders; this checks the loaded fact rows.
SELECT
    COUNT(*) AS fact_rows,
    COUNT_IF(payment_method <> 'NO_PAYMENT') AS rows_with_payment,
    COUNT_IF(payment_method = 'NO_PAYMENT') AS rows_without_payment
FROM dwh.gold.fact_orders f
JOIN dwh.gold.dim_payment p ON f.payment_id = p.payment_id;

-- Silver/Rejected row counts can be inspected in MinIO by partition.
