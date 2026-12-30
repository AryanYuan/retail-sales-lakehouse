# Databricks notebook source
from pyspark.sql import functions as F

dbutils.widgets.text("batch_id", "20261201")

batch_id = dbutils.widgets.get("batch_id")

schema = "workspace.retail_lakehouse"

raw_path = "/Volumes/workspace/retail_lakehouse/raw_files"

batch_path = f"{raw_path}/sales_incremental_{batch_id}"

bronze_table = f"{schema}.bronze_sales_incremental_{batch_id}"

df = (
    spark.read
    .option("header", "true")
    .csv(batch_path)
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
    .saveAsTable(bronze_table)

print(f"Batch {batch_id}: {df.count()} records loaded.")