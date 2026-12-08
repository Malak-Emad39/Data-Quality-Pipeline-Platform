from datetime import datetime, timezone

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import os

# This script runs from VS Code on the host machine, so use localhost endpoints.
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"

POSTGRES_JDBC_URL = os.getenv("POSTGRES_JDBC_URL", "jdbc:postgresql://localhost:5432/ecommerce_dq")
POSTGRES_USER = os.getenv("POSTGRES_USER", "admin")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "admin")

ICEBERG_CATALOG = "dwh"
ICEBERG_NAMESPACE = "gold"
ICEBERG_WAREHOUSE = "s3://gold/iceberg"

NO_PAYMENT = "NO_PAYMENT"
CITIES = ["Cairo", "Alexandria", "Giza", "Mansoura", "Tanta", "Zagazig"]
ICEBERG_VERSION = "1.6.1"


def create_spark_session() -> SparkSession:
    packages = ",".join(
        [
            f"org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:{ICEBERG_VERSION}",
            f"org.apache.iceberg:iceberg-aws-bundle:{ICEBERG_VERSION}",
            "org.apache.hadoop:hadoop-aws:3.3.4",
            "com.amazonaws:aws-java-sdk-bundle:1.12.262",
            "org.postgresql:postgresql:42.7.3",
        ]
    )

    spark = (
        SparkSession.builder
        .appName("Ecommerce-Star-Schema-DWH-Iceberg")
        .master("local[*]")
        .config("spark.jars.packages", packages)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        # Iceberg JDBC catalog: PostgreSQL stores catalog metadata.
        .config(f"spark.sql.catalog.{ICEBERG_CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{ICEBERG_CATALOG}.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
        .config(f"spark.sql.catalog.{ICEBERG_CATALOG}.uri", POSTGRES_JDBC_URL)
        .config(f"spark.sql.catalog.{ICEBERG_CATALOG}.jdbc.user", POSTGRES_USER)
        .config(f"spark.sql.catalog.{ICEBERG_CATALOG}.jdbc.password", POSTGRES_PASSWORD)
        .config(f"spark.sql.catalog.{ICEBERG_CATALOG}.warehouse", ICEBERG_WAREHOUSE)
        # Iceberg S3FileIO writes Iceberg data/metadata to MinIO.
        .config(f"spark.sql.catalog.{ICEBERG_CATALOG}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"spark.sql.catalog.{ICEBERG_CATALOG}.s3.endpoint", MINIO_ENDPOINT)
        .config(f"spark.sql.catalog.{ICEBERG_CATALOG}.s3.access-key-id", MINIO_ACCESS_KEY)
        .config(f"spark.sql.catalog.{ICEBERG_CATALOG}.s3.secret-access-key", MINIO_SECRET_KEY)
        .config(f"spark.sql.catalog.{ICEBERG_CATALOG}.s3.path-style-access", "true")
        .config(f"spark.sql.catalog.{ICEBERG_CATALOG}.client.region", "us-east-1")
        # Keep S3A settings for reading the existing Silver Parquet data.
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.python.use.daemon", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {ICEBERG_CATALOG}.{ICEBERG_NAMESPACE}")
    return spark


def build_dim_customer(orders: DataFrame) -> DataFrame:
    return (
        orders.select("customer_id").where(F.col("customer_id").isNotNull()).distinct()
        .withColumn("num", F.regexp_extract("customer_id", r"(\d+)$", 1))
        .withColumn("customer_name", F.concat(F.lit("Customer "), F.col("num")))
        .withColumn("email", F.concat(F.lit("customer"), F.col("num"), F.lit("@example.com")))
        .withColumn(
            "city",
            F.element_at(
                F.array(*[F.lit(c) for c in CITIES]),
                F.pmod(F.hash("customer_id"), F.lit(len(CITIES))) + 1,
            ),
        )
        .select("customer_id", "customer_name", "email", "city")
    )


def build_dim_order_status(orders: DataFrame) -> DataFrame:
    w = Window.orderBy("order_status")
    return (
        orders.select(F.col("status").alias("order_status"))
        .where(F.col("order_status").isNotNull()).distinct()
        .withColumn("order_status_id", F.row_number().over(w))
        .select("order_status_id", "order_status")
    )


def build_dim_payment(spark: SparkSession, payments: DataFrame) -> DataFrame:
    combos = (
        payments.select("payment_method", "payment_status")
        .where(F.col("payment_method").isNotNull() & F.col("payment_status").isNotNull())
        .distinct()
        .unionByName(
            spark.range(1).select(
                F.lit(NO_PAYMENT).alias("payment_method"),
                F.lit(NO_PAYMENT).alias("payment_status"),
            )
        )
    )
    w = Window.orderBy("payment_method", "payment_status")
    return (
        combos.withColumn("payment_id", F.row_number().over(w))
        .select("payment_id", "payment_method", "payment_status")
    )


def build_dim_date(orders: DataFrame) -> DataFrame:
    dates = (
        orders.select(F.to_date(F.to_timestamp("order_date")).alias("date"))
        .where(F.col("date").isNotNull())
        .distinct()
    )
    return dates.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_id"),
        "date",
        F.year("date").alias("year"),
        F.month("date").alias("month"),
        F.quarter("date").alias("quarter"),
    )


def save_iceberg(df: DataFrame, table_name: str, ingestion_date: str) -> None:
    """Create the Iceberg table once; replace only this batch's partition on reruns."""
    table_identifier = f"{ICEBERG_CATALOG}.{ICEBERG_NAMESPACE}.{table_name}"
    batch_df = df.withColumn("ingestion_date", F.lit(ingestion_date))

    if spark_table_exists(batch_df.sparkSession, table_identifier):
        batch_df.writeTo(table_identifier).overwritePartitions()
    else:
        (
            batch_df.writeTo(table_identifier)
            .using("iceberg")
            .tableProperty("format-version", "2")
            .partitionedBy("ingestion_date")
            .create()
        )

    row_count = batch_df.count()
    print(f"[iceberg] {table_identifier}: {row_count} rows (ingestion_date={ingestion_date})")


def spark_table_exists(spark: SparkSession, table_identifier: str) -> bool:
    try:
        return spark.catalog.tableExists(table_identifier)
    except Exception:
        return False


def main():
    ingestion_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    spark = create_spark_session()

    try:
        orders = (
            spark.read.parquet(f"s3a://silver/orders/ingestion_date={ingestion_date}/")
            .dropDuplicates(["order_id"])
        )
        payments = spark.read.parquet(f"s3a://silver/payments/ingestion_date={ingestion_date}/")

        dim_customer = build_dim_customer(orders)
        dim_order_status = build_dim_order_status(orders)
        dim_payment = build_dim_payment(spark, payments)
        dim_date = build_dim_date(orders)

        w = Window.partitionBy("order_id").orderBy(
            F.col("payment_date").desc_nulls_last(), F.col("payment_id")
        )
        pay_one = (
            payments.withColumn("_rn", F.row_number().over(w))
            .where(F.col("_rn") == 1)
            .select(
                "order_id",
                "payment_method",
                "payment_status",
                F.col("amount").alias("payment_amount"),
            )
        )

        fact_orders = (
            orders
            .withColumnRenamed("status", "order_status")
            .join(pay_one, "order_id", "left")
            .withColumn("payment_method", F.coalesce("payment_method", F.lit(NO_PAYMENT)))
            .withColumn("payment_status", F.coalesce("payment_status", F.lit(NO_PAYMENT)))
            .join(dim_order_status, "order_status")
            .join(dim_payment, ["payment_method", "payment_status"])
            .withColumn(
                "order_date_id",
                F.date_format(F.to_timestamp("order_date"), "yyyyMMdd").cast("int"),
            )
            .select(
                "order_id",
                "customer_id",
                "order_date_id",
                "order_status_id",
                "payment_id",
                F.col("total_amount").cast("decimal(12,2)").alias("total_amount"),
                F.col("payment_amount").cast("decimal(12,2)").alias("payment_amount"),
            )
        )

        for name, df in [
            ("dim_customer", dim_customer),
            ("dim_order_status", dim_order_status),
            ("dim_payment", dim_payment),
            ("dim_date", dim_date),
            ("fact_orders", fact_orders),
        ]:
            save_iceberg(df, name, ingestion_date)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
