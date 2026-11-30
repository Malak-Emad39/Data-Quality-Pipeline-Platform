from datetime import datetime, timezone

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

MINIO_ENDPOINT = "http://localhost:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"

PG_URL = "jdbc:postgresql://localhost:5432/ecommerce_dq"
PG_PROPS = {"user": "admin", "password": "admin", "driver": "org.postgresql.Driver"}

NO_PAYMENT = "NO_PAYMENT"
PAID_STATUSES = ["PAID", "SHIPPED", "DELIVERED"]


def create_spark_session() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("Ecommerce-Gold-Reports")
        .master("local[*]")
        .config(
            "spark.jars.packages",
            "org.apache.hadoop:hadoop-aws:3.3.4,"
            "com.amazonaws:aws-java-sdk-bundle:1.12.262,"
            "org.postgresql:postgresql:42.7.3",
        )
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
    return spark


# ---------------------------------------------------------------
# 1) كشف التناقض المالي ومطابقة الطلبات مع المدفوعات
# ---------------------------------------------------------------
def build_reconciliation_issues(spark: SparkSession, batch_date: str) -> DataFrame:
    fact_orders = spark.read.parquet("s3a://gold/fact_orders/")
    dim_order_status = spark.read.parquet("s3a://gold/dim_order_status/")
    dim_payment = spark.read.parquet("s3a://gold/dim_payment/")

    df = (
        fact_orders
        .join(dim_order_status, "order_status_id")
        .join(dim_payment, "payment_id")
    )

    total = F.col("total_amount").cast("double")
    paid = F.col("payment_amount").cast("double")
    diff = total - paid
    is_paid_status = F.col("order_status").isin(PAID_STATUSES)

    issue = (
        F.when(is_paid_status & (F.col("payment_status") == "FAILED"), "FAILED_PAYMENT")
        .when(is_paid_status & (F.col("payment_status") == NO_PAYMENT), "MISSING_PAYMENT")
        .when((F.col("payment_status") == "SUCCESS") & (diff > 0.005), "UNDERPAID")
        .when((F.col("payment_status") == "SUCCESS") & (diff < -0.005), "OVERPAID")
    )

    return (
        df.withColumn("issue_type", issue)
        .where(F.col("issue_type").isNotNull())
        .withColumn(
            "discrepancy_amount",
            F.round(
                F.when(F.col("issue_type").isin("FAILED_PAYMENT", "MISSING_PAYMENT"), total)
                .otherwise(F.abs(diff)),
                2,
            ),
        )
        .select(
            F.lit(batch_date).alias("batch_date"),
            "order_id",
            "customer_id",
            "order_status",
            "payment_method",
            "payment_status",
            total.alias("total_amount"),
            paid.alias("payment_amount"),
            "issue_type",
            "discrepancy_amount",
        )
        .orderBy(F.desc("discrepancy_amount"))
    )


# ---------------------------------------------------------------
# 2) تحليل أداء الدفع والمبيعات الضائعة
# ---------------------------------------------------------------
def build_payment_performance(spark: SparkSession, batch_date: str) -> DataFrame:
    fact_orders = spark.read.parquet("s3a://gold/fact_orders/")
    dim_payment = spark.read.parquet("s3a://gold/dim_payment/")

    # الأوردرات اللي ليها دفعة بس (نستبعد NO_PAYMENT عشان يبقى 4 صفوف: طرق الدفع الأربعة)
    df = (
        fact_orders.join(dim_payment, "payment_id")
        .where(F.col("payment_method") != NO_PAYMENT)
    )
    amt = F.col("payment_amount").cast("double")

    return (
        df.groupBy("payment_method")
        .agg(
            F.count("*").alias("total_transactions"),
            F.sum(F.when(F.col("payment_status") == "SUCCESS", 1).otherwise(0)).alias("successful_count"),
            F.sum(F.when(F.col("payment_status") == "FAILED", 1).otherwise(0)).alias("failed_count"),
            F.sum(F.when(F.col("payment_status") == "PENDING", 1).otherwise(0)).alias("pending_count"),
            F.round(F.sum(F.when(F.col("payment_status") == "SUCCESS", amt).otherwise(0.0)), 2).alias("collected_revenue"),
            F.round(F.sum(F.when(F.col("payment_status") == "FAILED", amt).otherwise(0.0)), 2).alias("lost_revenue"),
        )
        .withColumn(
            "success_rate_pct",
            F.round(F.col("successful_count") / F.col("total_transactions") * 100, 2),
        )
        .withColumn("batch_date", F.lit(batch_date))
        .select(
            "batch_date", "payment_method", "total_transactions", "successful_count",
            "failed_count", "pending_count", "success_rate_pct",
            "collected_revenue", "lost_revenue",
        )
        .orderBy(F.desc("total_transactions"))
    )


# ---------------------------------------------------------------
# 3) حوكمة جودة البيانات والأثر المالي للسجلات المرفوضة
# ---------------------------------------------------------------
def build_dq_governance(spark: SparkSession, batch_date: str) -> DataFrame:
    base = f"ingestion_date={batch_date}/"
    entities = [
        ("orders", "PostgreSQL", f"s3a://silver/orders/{base}", f"s3a://rejected/orders/{base}", "total_amount"),
        ("payments", "Payments API", f"s3a://silver/payments/{base}", f"s3a://rejected/payments/{base}", "amount"),
    ]

    parts = []
    for entity, source_system, silver_path, rejected_path, amt_col in entities:
        valid_df = spark.read.parquet(silver_path)
        rejected_df = spark.read.parquet(rejected_path)

        valid = valid_df.count()
        rejected = rejected_df.count()
        total = valid + rejected
        pass_rate = round(valid / total * 100, 2) if total > 0 else 100.0

        by_reason = (
            rejected_df
            .withColumn("reason", F.explode(F.split("rejection_reason", r" \| ")))
            .withColumn(
                "_amt",
                F.coalesce(F.greatest(F.col(amt_col).cast("double"), F.lit(0.0)), F.lit(0.0)),
            )
            .groupBy("reason")
            .agg(
                F.count("*").alias("rejected_records"),
                F.round(F.sum("_amt"), 2).alias("revenue_at_risk"),
            )
        )

        parts.append(
            by_reason.select(
                F.lit(batch_date).alias("batch_date"),
                F.lit(entity).alias("entity"),
                F.lit(source_system).alias("source_system"),
                F.col("reason").alias("rejection_reason"),
                "rejected_records",
                "revenue_at_risk",
                F.lit(total).cast("long").alias("total_records"),
                F.lit(valid).cast("long").alias("valid_records"),
                F.lit(float(pass_rate)).alias("pass_rate_pct"),
            )
        )

    result = parts[0].unionByName(parts[1])
    w = Window.partitionBy("entity").orderBy(F.desc("rejected_records"), "rejection_reason")
    return result.withColumn("reason_rank", F.row_number().over(w))


def save_report(df: DataFrame, name: str):
    df.cache()
    df.write.mode("overwrite").parquet(f"s3a://gold/{name}/")
    df.write.mode("overwrite").jdbc(PG_URL, f"reporting.{name}", properties=PG_PROPS)
    print(f"[report] {name}: {df.count()} rows")


def main():
    batch_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    spark = create_spark_session()

    save_report(build_reconciliation_issues(spark, batch_date), "agg_reconciliation_issues")
    save_report(build_payment_performance(spark, batch_date), "agg_payment_performance")
    save_report(build_dq_governance(spark, batch_date), "agg_dq_governance")

    spark.stop()


if __name__ == "__main__":
    main()