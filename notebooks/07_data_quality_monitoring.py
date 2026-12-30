# Databricks notebook source
from pyspark.sql import functions as F
from uuid import uuid4

schema = "workspace.retail_lakehouse"

run_id = str(uuid4())

results = []

# COMMAND ----------

def run_check(check_name, actual, expected):

    status = "PASS" if actual == expected else "FAIL"

    results.append((
        run_id,
        check_name,
        str(actual),
        str(expected),
        status
    ))

    print(
        f"{check_name}: {status} | "
        f"Actual: {actual} | Expected: {expected}"
    )

# COMMAND ----------

sales = spark.table(
    f"{schema}.silver_sales_transactions"
)

total_records = sales.count()

distinct_transactions = (
    sales.select("transaction_id")
    .distinct()
    .count()
)

run_check(
    "Transaction ID uniqueness",
    distinct_transactions,
    total_records
)

run_check(
    "Null transaction IDs",
    sales.filter(
        F.col("transaction_id").isNull()
    ).count(),
    0
)

run_check(
    "Missing mandatory values",
    sales.filter(
        F.col("store_id").isNull() |
        F.col("product_id").isNull() |
        F.col("customer_id").isNull() |
        F.col("quantity").isNull() |
        F.col("unit_price").isNull() |
        F.col("transaction_date").isNull() |
        F.col("sales_amount").isNull()
    ).count(),
    0
)

run_check(
    "Invalid quantity or price",
    sales.filter(
        (F.col("quantity") <= 0) |
        (F.col("unit_price") <= 0)
    ).count(),
    0
)

run_check(
    "Incorrect sales calculations",
    sales.filter(
        F.col("sales_amount") !=
        (F.col("quantity") * F.col("unit_price"))
        .cast("decimal(14,2)")
    ).count(),
    0
)

# COMMAND ----------

masters = [
    ("store_id", "silver_store_master"),
    ("product_id", "silver_product_master"),
    ("customer_id", "silver_customer_master")
]

for key, table_name in masters:

    master = spark.table(
        f"{schema}.{table_name}"
    ).select(key)

    missing_records = (
        sales.join(
            master,
            key,
            "left_anti"
        ).count()
    )

    run_check(
        f"Missing {key} mapping",
        missing_records,
        0
    )

# COMMAND ----------

silver_metrics = sales.agg(
    F.sum("sales_amount").alias("total_sales"),
    F.count("transaction_id").alias("total_transactions")
).first()

gold_tables = [
    "gold_daily_sales",
    "gold_store_sales",
    "gold_region_sales",
    "gold_product_sales"
]

for table_name in gold_tables:

    metrics = (
        spark.table(f"{schema}.{table_name}")
        .agg(
            F.sum("total_sales").alias("total_sales"),
            F.sum("total_transactions")
            .alias("total_transactions")
        )
        .first()
    )

    run_check(
        f"{table_name} sales reconciliation",
        metrics["total_sales"],
        silver_metrics["total_sales"]
    )

    run_check(
        f"{table_name} transaction reconciliation",
        metrics["total_transactions"],
        silver_metrics["total_transactions"]
    )

# COMMAND ----------

run_check(
    "Final transaction count",
    total_records,
    110000
)

quarantine_count = spark.table(
    f"{schema}.silver_sales_quarantine_20261201"
).count()

run_check(
    "Expected quarantined records",
    quarantine_count,
    50
)

run_check(
    "Expected new transactions",
    sales.filter(
        F.col("transaction_id").between(100001, 110000)
    ).count(),
    10000
)

run_check(
    "Expected corrected transactions",
    sales.filter(
        F.col("updated_at") ==
        F.lit("2026-12-01 11:00:00").cast("timestamp")
    ).count(),
    500
)

# COMMAND ----------

quality_results = (
    spark.createDataFrame(
        results,
        [
            "run_id",
            "check_name",
            "actual_value",
            "expected_value",
            "status"
        ]
    )
    .withColumn(
        "checked_at",
        F.current_timestamp()
    )
)

quality_results.write \
    .format("delta") \
    .mode("append") \
    .saveAsTable(
        f"{schema}.data_quality_audit"
    )

display(quality_results)

# COMMAND ----------

display(
    quality_results
    .groupBy("status")
    .count()
)

# COMMAND ----------

failed_checks = quality_results.filter(
    F.col("status") == "FAIL"
).count()

if failed_checks > 0:
    raise RuntimeError(
        f"Data quality failed: {failed_checks} checks."
    )

print("All data quality checks passed.")