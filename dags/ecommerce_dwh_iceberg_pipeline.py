from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="ecommerce_dwh_iceberg_pipeline",
    description="PostgreSQL/API -> MinIO Bronze -> Silver DQ -> Iceberg Gold -> Trino/Power BI",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["ecommerce", "minio", "iceberg", "trino", "powerbi"],
) as dag:

    seed_demo_data = BashOperator(
        task_id="seed_demo_data",
        bash_command="python /opt/airflow/scripts/seed_db.py",
    )

    ingest_postgres_orders = BashOperator(
        task_id="ingest_postgres_orders_to_bronze",
        bash_command="python /opt/airflow/scripts/postgers_ingestion.py",
    )

    ingest_api_payments = BashOperator(
        task_id="ingest_api_payments_to_bronze",
        bash_command="python /opt/airflow/scripts/api_ingestion_to_minio.py",
    )

    bronze_to_silver_dq = BashOperator(
        task_id="bronze_to_silver_data_quality",
        bash_command="python /opt/airflow/scripts/dq_bronze_to_silver.py",
    )

    silver_to_gold_iceberg = BashOperator(
        task_id="build_star_schema_iceberg",
        bash_command="python /opt/airflow/scripts/star_schema_to_dwh_iceberg.py",
    )

    gold_iceberg_reports = BashOperator(
        task_id="build_gold_iceberg_reports",
        bash_command="python /opt/airflow/scripts/gold_reports_iceberg.py",
    )

    (
        seed_demo_data
        >> [ingest_postgres_orders, ingest_api_payments]
        >> bronze_to_silver_dq
        >> silver_to_gold_iceberg
        >> gold_iceberg_reports
    )
