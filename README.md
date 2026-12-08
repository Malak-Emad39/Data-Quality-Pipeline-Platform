# Ecommerce DWH — Airflow + MinIO + Spark + Iceberg + Trino + Power BI

This is a complete project folder based on the files supplied in the conversation. It adds an Airflow `dags/` directory and a DAG that orchestrates the demo pipeline.

## Folder layout

```text
ecommerce_dwh_iceberg_trino_airflow/
├── docker-compose.yml
├── airflow/
│   └── Dockerfile
├── dags/
│   └── ecommerce_dwh_iceberg_pipeline.py
├── scripts/
│   ├── seed_db.py
│   ├── postgers_ingestion.py
│   ├── api_ingestion_to_minio.py
│   ├── dq_bronze_to_silver.py
│   ├── star_schema_to_dwh_iceberg.py
│   └── gold_reports_iceberg.py
├── trino/
│   └── etc/
│       ├── config.properties
│       ├── node.properties
│       ├── jvm.config
│       ├── log.properties
│       └── catalog/dwh.properties
└── docs/verify_gold.sql
```

## Run it on Windows

1. Extract this ZIP into a new folder, for example `Downloads\ecommerce-dwh-elt`.
2. Open that extracted folder in VS Code. The `docker-compose.yml` must be at the root.
3. Ensure Docker Desktop is running.
4. In the VS Code terminal run:

```powershell
docker compose up -d --build
```

The first build may take several minutes because it builds an Airflow image with Java and PySpark dependencies.

5. Check services:

```powershell
docker compose ps
```

6. Open Airflow:
   - URL: http://localhost:8081
   - Username: `admin`
   - Password: `admin`

7. In Airflow, find `ecommerce_dwh_iceberg_pipeline`, unpause if needed, and click Trigger DAG. It is manual-only (`schedule=None`).

## Generated demo volume

- PostgreSQL seed: exactly **50,000 orders** per run (49,992 normal rows + 8 intentional data-quality test anomalies).
- Payments API simulator: exactly **15,000 payment records** per run (14,995 normal rows + 5 intentional data-quality test anomalies).
- API pagination uses 500 records per page (30 pages), instead of the previous small demo volume.

The API script in this project simulates a paginated payment gateway response; it does not call a live third-party API.

The DAG runs these tasks in order:
1. `seed_demo_data`
2. PostgreSQL and API ingestion to Bronze (in parallel)
3. Bronze to Silver data quality
4. Silver to Gold Iceberg Star Schema
5. Gold Iceberg aggregate reports

**Important:** `seed_db.py` drops and recreates the demo `orders` table. The DAG includes it so a fresh demo run is self-contained. Do not use this seeding task against production data.

## Trino verification

Trino is exposed at http://localhost:8083. Run:

```powershell
docker exec -it dq_trino trino --server http://localhost:8080 --catalog dwh --schema gold
```

Then:

```sql
SHOW SCHEMAS FROM dwh;
SHOW TABLES FROM dwh.gold;
SELECT * FROM dwh.gold.fact_orders LIMIT 10;
```

## Power BI

Install a 64-bit Trino-compatible ODBC driver (for example, Starburst ODBC). Create a DSN with:
- Host: `localhost`
- Port: `8083`
- Catalog: `dwh`
- Schema: `gold`
- User: `admin` (if required by the driver; Trino is configured without password authentication in this local demo)

Then Power BI Desktop → Get Data → ODBC → select the DSN → choose `dwh.gold` tables. Start with Import mode. Validate the specific driver's DirectQuery support separately.

Driver reference: https://docs.starburst.io/clients/odbc/odbc-v2-archive.html

## Notes

- The supplied Spark jobs use Spark 3.5.1 and Iceberg 1.6.1 and download Maven packages on first run; internet access may be required.
- The Airflow image installs Java 17, PySpark 3.5.1, boto3, pandas, SQLAlchemy, and PostgreSQL driver.
- The scripts default to `localhost` for running directly on Windows, but use environment variables supplied by Docker Compose when run inside Airflow.
- Trino and Spark use the same Iceberg JDBC catalog name (`dwh`), namespace (`gold`), PostgreSQL database, and MinIO warehouse (`s3://gold/iceberg`).
- Credentials are demo defaults. Do not expose these services publicly or use them in production.
- If ports are already in use, change the host-side ports in `docker-compose.yml`.
