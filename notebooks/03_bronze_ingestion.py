# Databricks notebook source
from pyspark.sql import functions as F

raw_path = "/Volumes/workspace/retail_lakehouse/raw_files"

target_schema = "workspace.retail_lakehouse"

# COMMAND ----------

def ingest_bronze(source_name, table_name):

    df = (
        spark.read
        .format("csv")
        .option("header", "true")
        .option("inferSchema", "false")
        .load(f"{raw_path}/{source_name}")
        .select(
            "*",
            F.col("_metadata.file_path").alias("source_file")
        )
        .withColumn(
            "ingestion_timestamp",
            F.current_timestamp()
        )
    )

    df.write \
        .format("delta") \
        .mode("overwrite") \
        .saveAsTable(
            f"{target_schema}.{table_name}"
        )

    print(f"Successfully loaded: {table_name}")

# COMMAND ----------

datasets = {
    "store_master": "bronze_store_master",
    "product_master": "bronze_product_master",
    "customer_master": "bronze_customer_master",
    "sales_transactions": "bronze_sales_transactions"
}

for source, target in datasets.items():
    ingest_bronze(source, target)

# COMMAND ----------

validation = []

for source, target in datasets.items():

    source_count = (
        spark.read
        .option("header", "true")
        .csv(f"{raw_path}/{source}")
        .count()
    )

    target_count = spark.table(
        f"{target_schema}.{target}"
    ).count()

    validation.append((
        target,
        source_count,
        target_count,
        source_count - target_count,
        "PASS" if source_count == target_count else "FAIL"
    ))

display(
    spark.createDataFrame(
        validation,
        [
            "table_name",
            "source_count",
            "target_count",
            "difference",
            "status"
        ]
    )
)

# COMMAND ----------

display(
    spark.sql("""
        DESCRIBE DETAIL
        workspace.retail_lakehouse.bronze_sales_transactions
    """)
)