# Gold Layer & Data Warehouse (Star Schema)

This document covers **Person 3: Data Processing & Warehouse**. It takes the clean data produced by the Data Quality gate (Silver) and turns it into:

1. A **Star Schema** data warehouse in PostgreSQL (`dwh` schema), mirrored as Parquet in the MinIO `gold` bucket.
2. Three **business reports** (`reporting` schema) ready to be plugged into Power BI.
3. The teammate-built **aggregate tables** (daily revenue, status summary, payment method breakdown, DQ summary) in the MinIO `gold` bucket.

```text
Silver / Rejected (MinIO, Parquet)
        |
        +--> src/transformation/star_schema_to_dwh.py --> PostgreSQL dwh.*  (+ MinIO gold/dim_*, gold/fact_orders)
        |
        +--> src/transformation/gold_reports.py       --> PostgreSQL reporting.*  (+ MinIO gold/agg_*)
        |
        +--> src/transform_silver_to_gold.py          --> MinIO gold/daily_revenue, order_status_summary,
                                                          payment_method_breakdown, data_quality_summary
```

---

## 1. Files Owned by This Stage

| File | Purpose |
| :--- | :--- |
| `sql/dwh_ddl.sql` | Drops and recreates the `dwh` schema with Primary Keys and Foreign Keys. Also creates the `reporting` schema. |
| `src/transformation/star_schema_to_dwh.py` | Builds the 4 dimensions and the fact table from Silver, writes them to MinIO `gold/` and loads them into PostgreSQL `dwh.*`. |
| `src/transformation/gold_reports.py` | Builds the 3 business reports from the warehouse and Silver/Rejected, writes them to MinIO `gold/` and PostgreSQL `reporting.*`. |
| `src/transform_silver_to_gold.py` | Aggregate tables (daily revenue, order status summary, payment method breakdown, DQ summary) written to MinIO `gold/<table>/ingestion_date=YYYY-MM-DD/`. |

---

## 2. Inputs (Produced by Earlier Stages)

All paths are partitioned by `ingestion_date=YYYY-MM-DD`, which is **today's UTC date** at run time.

| Path | Content |
| :--- | :--- |
| `s3a://silver/orders/ingestion_date=.../` | Valid orders (Parquet) |
| `s3a://silver/payments/ingestion_date=.../` | Valid payments (Parquet) |
| `s3a://rejected/orders/ingestion_date=.../` | Rejected orders with `rejection_reason` |
| `s3a://rejected/payments/ingestion_date=.../` | Rejected payments with `rejection_reason` |

> Every script computes the date with `datetime.now(timezone.utc)`. Run the **whole chain on the same UTC day**, otherwise a script will look for a Silver folder that does not exist.

---

## 3. Star Schema Design

One central fact table (`fact_orders`) surrounded by four dimensions.

```text
                      dim_customer
                      -------------------
                      customer_id (PK)
                      customer_name
                      email
                      city
                            |
 dim_order_status           v                  dim_payment
 ------------------   +-----------------+      ---------------------
 order_status_id (PK) |   fact_orders   |      payment_id (PK)
 order_status    ---> | order_id (PK)   | <--- payment_method
                      | customer_id FK  |      payment_status
                      | order_date_id FK|
 dim_date        ---> | order_status_id FK|
 ------------------   | payment_id FK   |
 date_id (PK)         | total_amount    |
 date                 | payment_amount  |
 year                 +-----------------+
 month
 quarter
```

### Tables

| Table | Grain / Rows | Key | Notes |
| :--- | :--- | :--- | :--- |
| `dwh.dim_customer` | One row per customer | `customer_id` (PK) | See "Generated customer attributes" below |
| `dwh.dim_order_status` | One row per order status | `order_status_id` (PK, surrogate) | 5 rows: CANCELLED, DELIVERED, PAID, PENDING, SHIPPED |
| `dwh.dim_payment` | One row per (payment_method, payment_status) combination | `payment_id` (PK, surrogate) | 4 methods x 3 statuses = 12 rows, plus 1 special row `NO_PAYMENT` = 13 |
| `dwh.dim_date` | One row per calendar date found in the orders | `date_id` (PK, format `yyyyMMdd`, e.g. `20261130`) | Columns: date, year, month, quarter |
| `dwh.fact_orders` | **One row per order** | `order_id` (PK) | 4 Foreign Keys, 2 measures |

`fact_orders` columns:

| Column | Type | Description |
| :--- | :--- | :--- |
| `order_id` | VARCHAR(30) | PK |
| `customer_id` | VARCHAR(20) | FK to `dim_customer` |
| `order_date_id` | INT | FK to `dim_date` |
| `order_status_id` | INT | FK to `dim_order_status` |
| `payment_id` | INT | FK to `dim_payment` |
| `total_amount` | NUMERIC(12,2) | Order amount (measure) |
| `payment_amount` | NUMERIC(12,2) | Amount of the order's payment, NULL if the order has no payment (measure) |

---

## 4. Transformation Logic (`star_schema_to_dwh.py`)

1. **Run the DDL**: `run_ddl()` executes `sql/dwh_ddl.sql` through `psycopg2`. It does `DROP SCHEMA dwh CASCADE` and recreates all tables empty, so every run starts clean.
2. **Read Silver** orders and payments for today's `ingestion_date`.
3. **Build dimensions**
   - `dim_customer`: distinct `customer_id` from orders.
   - `dim_order_status`: distinct statuses, surrogate key via `row_number()` ordered by status.
   - `dim_payment`: distinct (method, status) pairs from payments, plus the `NO_PAYMENT` row, surrogate key via `row_number()`.
   - `dim_date`: distinct order dates, `date_id = yyyyMMdd`.
4. **Pick one payment per order**: window over `order_id` ordered by `payment_date` descending, keep row 1 (the latest payment).
5. **Build `fact_orders`**: Silver orders LEFT JOIN the chosen payment. Orders without a payment get `payment_method = payment_status = NO_PAYMENT` (and `payment_amount = NULL`). Then join to the dimensions to replace text values with surrogate keys, and compute `order_date_id`.
6. **Load**: for each table, in this order, write Parquet to `s3a://gold/<table>/` (overwrite) and append to `dwh.<table>` through JDBC. Dimensions are loaded **before** the fact because of the Foreign Keys.

### Generated customer attributes

The source system only provides `customer_id`. To match the design, `customer_name`, `email` and `city` are **generated deterministically** from `customer_id`:

- `customer_name` = `"Customer <number>"`
- `email` = `customer<number>@example.com`
- `city` = one of `Cairo, Alexandria, Giza, Mansoura, Tanta, Zagazig`, chosen by hashing `customer_id` (same id always gives the same city).

These are demo values. If real customer data becomes available, add the columns to the source (`seed_db.py`) and replace `build_dim_customer()`.

---

## 5. Business Reports (`gold_reports.py`)

Reports are written to MinIO `s3a://gold/<report>/` and to PostgreSQL `reporting.<report>` (overwrite on every run). They live in a separate schema so the DDL (which drops `dwh`) never deletes them.

### 5.1 `agg_reconciliation_issues` (financial reconciliation)

Finds orders whose status and payment contradict each other. Source: `fact_orders` + `dim_order_status` + `dim_payment`.

| `issue_type` | Rule | `discrepancy_amount` |
| :--- | :--- | :--- |
| `FAILED_PAYMENT` | Order is `PAID`, `SHIPPED` or `DELIVERED` but payment status is `FAILED` | `total_amount` |
| `MISSING_PAYMENT` | Order is `PAID`, `SHIPPED` or `DELIVERED` but has no payment (`NO_PAYMENT`) | `total_amount` |
| `UNDERPAID` | Payment `SUCCESS` and `total_amount - payment_amount > 0.005` | `abs(difference)` |
| `OVERPAID` | Payment `SUCCESS` and `total_amount - payment_amount < -0.005` | `abs(difference)` |

Columns: `batch_date, order_id, customer_id, order_status, payment_method, payment_status, total_amount, payment_amount, issue_type, discrepancy_amount`. Orders without any issue (matched) are not listed.

### 5.2 `agg_payment_performance` (payment methods)

One row per payment method (4 rows, `NO_PAYMENT` excluded). Source: `fact_orders` + `dim_payment`.

Columns: `batch_date, payment_method, total_transactions, successful_count, failed_count, pending_count, success_rate_pct, collected_revenue, lost_revenue`

- `success_rate_pct` = successful / total x 100
- `collected_revenue` = sum of `payment_amount` where status is `SUCCESS`
- `lost_revenue` = sum of `payment_amount` where status is `FAILED`

Designed to be shown as a Bar Chart in Power BI.

### 5.3 `agg_dq_governance` (data quality and financial impact)

Source: Silver and Rejected of both entities. The `rejection_reason` column (multiple reasons separated by ` | `) is split so each reason is counted separately.

Columns: `batch_date, entity, source_system, rejection_reason, rejected_records, revenue_at_risk, total_records, valid_records, pass_rate_pct, reason_rank`

- `entity` / `source_system`: `orders` / PostgreSQL and `payments` / Payments API.
- `revenue_at_risk`: sum of positive `total_amount` (orders) or `amount` (payments) of the rejected records for that reason.
- `pass_rate_pct`: valid / total x 100 for the entity (Source Health Score).
- `reason_rank`: ranking of reasons inside each entity by number of rejected records (Root Cause Breakdown).

---

## 6. Aggregate Tables (`transform_silver_to_gold.py`)

Written to `s3a://gold/<table>/ingestion_date=YYYY-MM-DD/`.

| Table | Content |
| :--- | :--- |
| `daily_revenue` | Revenue and order count per day, counting only `PAID`, `SHIPPED`, `DELIVERED` orders |
| `order_status_summary` | Order count, total and average amount per status |
| `payment_method_breakdown` | `SUCCESS` payments per method with count, total, average and percentage of all payments |
| `data_quality_summary` | Per entity: total, valid, rejected records, rejection rate and a JSON breakdown by reason |

---

## 7. How to Run (Windows PowerShell)

### 7.1 Prerequisites

| Requirement | Details |
| :--- | :--- |
| Docker Desktop | Running |
| Java | JDK 17 (Temurin) with `JAVA_HOME` set |
| Python | 3.12 inside a virtual environment (`.venv`) |
| Python packages | `pip install boto3 pandas faker pyspark==3.5.1 psycopg2-binary sqlalchemy` |
| Hadoop binaries (Windows only) | `winutils.exe` and `hadoop.dll` inside `C:\hadoop\bin` |

### 7.2 Start the infrastructure

```powershell
docker compose up -d postgres minio adminer
```

MinIO creates the `bronze`, `silver`, `gold` and `rejected` buckets automatically.

### 7.3 Environment variables (every new PowerShell window)

```powershell
cd C:\Users\TPC\Data-Quality-Pipeline-Platform
.venv\Scripts\Activate.ps1

$jdk = (Get-ChildItem "C:\Program Files\Eclipse Adoptium" | Where-Object Name -like "jdk-17*" | Select-Object -First 1).FullName
$env:JAVA_HOME = $jdk
$env:Path = "$env:JAVA_HOME\bin;$env:Path"
$env:HADOOP_HOME = "C:\hadoop"
$env:Path = "$env:HADOOP_HOME\bin;$env:Path"
$env:PYSPARK_PYTHON = (Get-Command python).Source
$env:PYSPARK_DRIVER_PYTHON = $env:PYSPARK_PYTHON
```

On Linux, macOS or WSL only the activation of the virtual environment and a working Java are needed.

### 7.4 Full pipeline, in this exact order

```powershell
# Phase 1 (ingestion and data quality)
python src/ingestion_to_minio_Code/seed_db.py
python src/ingestion_to_minio_Code/postgers_ingestion.py
python src/ingestion_to_minio_Code/api_ingestion_to_minio.py
python src/validation/dq_bronze_to_silver.py

# This stage (Gold and Warehouse)
python src/transformation/star_schema_to_dwh.py
python src/transformation/gold_reports.py
python src/transform_silver_to_gold.py      # optional aggregate tables
```

To keep the output in a file and print only the key lines:

```powershell
python src/transformation/star_schema_to_dwh.py *> dwh_output.txt
Select-String -Path dwh_output.txt -Pattern "\[dwh\]|Caused by"

python src/transformation/gold_reports.py *> reports_output.txt
Select-String -Path reports_output.txt -Pattern "\[report\]|Caused by"
```

The first run of each script downloads the Spark packages (`hadoop-aws`, `aws-java-sdk-bundle`, `postgresql` JDBC driver), so it takes longer.

---

## 8. Verify the Results

### 8.1 Expected console output

```text
[dwh] schema recreated from ...\sql\dwh_ddl.sql
[dwh] dim_customer: ~43 rows (varies, random seed)
[dwh] dim_order_status: 5 rows
[dwh] dim_payment: 13 rows
[dwh] dim_date: 8 rows
[dwh] fact_orders: ~100-102 rows (= valid orders in Silver)

[report] agg_reconciliation_issues: ~50-60 rows (varies)
[report] agg_payment_performance: 4 rows
[report] agg_dq_governance: ~7 rows
```

### 8.2 PostgreSQL checks

```powershell
# 5 tables in dwh
docker exec -it dq_postgres psql -U admin -d ecommerce_dq -P pager=off -c "\dt dwh.*"

# 1 Primary Key and 4 Foreign Keys on the fact table
docker exec -it dq_postgres psql -U admin -d ecommerce_dq -P pager=off -c "\d dwh.fact_orders"

# Analytical query joining all dimensions
docker exec -it dq_postgres psql -U admin -d ecommerce_dq -P pager=off -c "SELECT c.city, s.order_status, p.payment_method, COUNT(*) AS orders, SUM(f.total_amount) AS total FROM dwh.fact_orders f JOIN dwh.dim_customer c USING (customer_id) JOIN dwh.dim_order_status s USING (order_status_id) JOIN dwh.dim_payment p USING (payment_id) GROUP BY c.city, s.order_status, p.payment_method ORDER BY total DESC LIMIT 5;"

# Reports
docker exec -it dq_postgres psql -U admin -d ecommerce_dq -P pager=off -c "SELECT * FROM reporting.agg_payment_performance;"
docker exec -it dq_postgres psql -U admin -d ecommerce_dq -P pager=off -c "SELECT issue_type, COUNT(*) AS orders, ROUND(SUM(discrepancy_amount)::numeric,2) AS total_discrepancy FROM reporting.agg_reconciliation_issues GROUP BY issue_type ORDER BY total_discrepancy DESC;"
docker exec -it dq_postgres psql -U admin -d ecommerce_dq -P pager=off -c "SELECT entity, rejection_reason, rejected_records, revenue_at_risk, pass_rate_pct, reason_rank FROM reporting.agg_dq_governance ORDER BY entity, reason_rank;"
```

### 8.3 UIs

| Tool | URL | Login |
| :--- | :--- | :--- |
| MinIO Console | `http://localhost:9001` | `minioadmin` / `minioadmin` (bucket `gold`) |
| Adminer | `http://localhost:8082` | System `PostgreSQL`, Server `postgres`, User `admin`, Password `admin`, Database `ecommerce_dq` |

---

## 9. Connection Details

| Service | Value |
| :--- | :--- |
| PostgreSQL | host `localhost`, port `5432`, database `ecommerce_dq`, user `admin`, password `admin` |
| MinIO API | `http://localhost:9000`, user `minioadmin`, password `minioadmin` |
| Schemas | `dwh` (star schema), `reporting` (business reports) |

---

## 10. Design Decisions and Known Limitations

- **Surrogate keys are regenerated on every run.** `order_status_id` and `payment_id` are assigned with `row_number()`, so the same status can receive a different id between runs. This is safe inside one run because the whole `dwh` schema is rebuilt together.
- **The warehouse holds the latest batch only.** The DDL drops `dwh` on every run, so there is no history. Keeping history would require appending with an incremental load and stable keys.
- **One payment per order.** The fact stores the latest payment of each order. If an order had several payments, earlier ones are not represented. With the current data (one payment per order) no information is lost.
- **Orders without a payment are kept** with `payment_method = payment_status = NO_PAYMENT`, so no order disappears from the analysis. They are excluded from `agg_payment_performance`.
- **Test data is random.** Payment amounts and order statuses are generated independently, so the reconciliation report finds many `UNDERPAID`/`OVERPAID` and `FAILED_PAYMENT` cases. This is expected and proves the rules work.
- **Reports are separated from the warehouse** (`reporting` schema) so rebuilding `dwh` never deletes them.
- **Foreign Keys force the load order**: dimensions first, then the fact.

---

## 11. What Can Be Built Next

- **Orchestration (Airflow):** chain the tasks in this order, with retries:
  `seed_db` -> `[postgers_ingestion, api_ingestion_to_minio]` -> `dq_bronze_to_silver` -> `star_schema_to_dwh` -> `gold_reports` (and optionally `transform_silver_to_gold`).
- **Power BI:** connect to PostgreSQL and use `reporting.*` for the report pages, `dwh.*` for ad hoc analysis, and the `data_quality_summary` / `agg_dq_governance` tables for the data quality page.
- **Improvements:** accept the batch date as a script argument (instead of always using today), incremental loads with history, and real customer attributes from the source.
