import json
from datetime import datetime, timezone

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

MINIO_ENDPOINT = "http://localhost:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"


def create_spark_session() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("Ecommerce-Silver-To-Gold")
        .master("local[*]")
        .config(
            "spark.jars.packages",
            "org.apache.hadoop:hadoop-aws:3.3.4,"
            "com.amazonaws:aws-java-sdk-bundle:1.12.262",
        )
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_silver_data(spark: SparkSession, ingestion_date: str):
    orders_df = spark.read.parquet(f"s3a://silver/orders/ingestion_date={ingestion_date}/")
    payments_df = spark.read.parquet(f"s3a://silver/payments/ingestion_date={ingestion_date}/")
    return orders_df, payments_df


def read_rejected_data(spark: SparkSession, ingestion_date: str):
    rejected_orders_df = spark.read.parquet(f"s3a://rejected/orders/ingestion_date={ingestion_date}/")
    rejected_payments_df = spark.read.parquet(f"s3a://rejected/payments/ingestion_date={ingestion_date}/")
    return rejected_orders_df, rejected_payments_df


def inspect_data(orders_df: DataFrame, payments_df: DataFrame):
    print("\n========== SILVER ORDERS ==========")
    orders_df.printSchema()
    orders_df.show(5, truncate=False)

    print("\n========== SILVER PAYMENTS ==========")
    payments_df.printSchema()
    payments_df.show(5, truncate=False)


def prepare_orders_for_gold(orders_df: DataFrame) -> DataFrame:
    orders_df = orders_df.withColumn("order_date", F.to_date("order_date"))
    orders_df = orders_df.withColumn("total_amount", F.col("total_amount").cast("double"))
    return orders_df


def build_daily_revenue(orders_df: DataFrame) -> DataFrame:
    return (
        orders_df
        .filter(F.col("status").isin("PAID", "SHIPPED", "DELIVERED"))
        .groupBy("order_date")
        .agg(
            F.sum("total_amount").alias("daily_revenue"),
            F.countDistinct("order_id").alias("total_orders"),
        )
        .orderBy("order_date")
    )


def build_order_status_summary(orders_df: DataFrame) -> DataFrame:
    return (
        orders_df
        .groupBy("status")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("total_amount").alias("total_amount"),
            F.avg("total_amount").alias("avg_order_amount"),
        )
        .orderBy("status")
    )


def build_payment_method_breakdown(payments_df: DataFrame) -> DataFrame:
    successful_payments_df = payments_df.filter(F.col("payment_status") == "SUCCESS")

    payment_summary_df = (
        successful_payments_df
        .groupBy("payment_method")
        .agg(
            F.countDistinct("payment_id").alias("total_payments"),
            F.sum("amount").alias("total_amount"),
            F.avg("amount").alias("avg_payment_amount"),
        )
    )

    window = Window.partitionBy()

    payment_summary_df = payment_summary_df.withColumn(
        "payment_percentage",
        F.round(F.col("total_payments") / F.sum("total_payments").over(window) * 100, 2),
    )

    return payment_summary_df.orderBy(F.desc("total_payments"))


def build_dq_summary(
    spark: SparkSession,
    ingestion_date: str,
    orders_df: DataFrame,
    payments_df: DataFrame,
    rejected_orders_df: DataFrame,
    rejected_payments_df: DataFrame,
) -> DataFrame:
    entities = [
        ("orders", orders_df, rejected_orders_df),
        ("payments", payments_df, rejected_payments_df),
    ]

    summary_dfs = []

    for entity, valid_df, rejected_df in entities:
        valid_count = valid_df.count()
        rejected_count = rejected_df.count()
        total_count = valid_count + rejected_count

        rejection_rate = (
            round((rejected_count / total_count) * 100, 2) if total_count > 0 else 0.0
        )

        reason_counts = rejected_df.groupBy("rejection_reason").count().collect()
        reason_breakdown = {
            str(row["rejection_reason"]): row["count"] for row in reason_counts
        }

        summary_dfs.append(
            spark.range(1).select(
                F.lit(ingestion_date).alias("batch_date"),
                F.lit(entity).alias("entity"),
                F.lit(total_count).cast("long").alias("total_records"),
                F.lit(valid_count).cast("long").alias("valid_records"),
                F.lit(rejected_count).cast("long").alias("rejected_records"),
                F.lit(float(rejection_rate)).cast("double").alias("rejection_rate"),
                F.lit(json.dumps(reason_breakdown)).alias("rejection_reason_breakdown"),
            )
        )

    result = summary_dfs[0]
    for df in summary_dfs[1:]:
        result = result.unionByName(df)
    return result
def save_gold_outputs(
    daily_revenue_df: DataFrame,
    order_status_df: DataFrame,
    payment_method_df: DataFrame,
    dq_summary_df: DataFrame,
    ingestion_date: str,
):
    outputs = {
        "daily_revenue": daily_revenue_df,
        "order_status_summary": order_status_df,
        "payment_method_breakdown": payment_method_df,
        "data_quality_summary": dq_summary_df,
    }

    for table_name, df in outputs.items():
        output_path = f"s3a://gold/{table_name}/ingestion_date={ingestion_date}/"
        df.write.mode("overwrite").parquet(output_path)
        print(f"Saved {table_name} to {output_path}")


def main():
    ingestion_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    spark = create_spark_session()

    orders_df, payments_df = read_silver_data(spark, ingestion_date)
    rejected_orders_df, rejected_payments_df = read_rejected_data(spark, ingestion_date)
    inspect_data(orders_df, payments_df)

    orders_prepared_df = prepare_orders_for_gold(orders_df)

    daily_revenue_df = build_daily_revenue(orders_prepared_df)
    order_status_df = build_order_status_summary(orders_prepared_df)
    payment_method_df = build_payment_method_breakdown(payments_df)

    dq_summary_df = build_dq_summary(
        spark,
        ingestion_date,
        orders_df,
        payments_df,
        rejected_orders_df,
        rejected_payments_df,
    )

    print("\n========== GOLD: ORDER STATUS SUMMARY ==========")
    order_status_df.show(truncate=False)

    print("\n========== GOLD: PAYMENT METHOD BREAKDOWN ==========")
    payment_method_df.show(truncate=False)

    print("\n========== GOLD: DAILY REVENUE ==========")
    daily_revenue_df.show(truncate=False)

    print("\n========== GOLD: DATA QUALITY SUMMARY ==========")
    dq_summary_df.show(truncate=False)

    save_gold_outputs(
        daily_revenue_df,
        order_status_df,
        payment_method_df,
        dq_summary_df,
        ingestion_date,
    )

    spark.stop()


if __name__ == "__main__":
    main()