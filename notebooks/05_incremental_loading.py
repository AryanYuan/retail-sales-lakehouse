# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

schema = "workspace.retail_lakehouse"

# COMMAND ----------

existing_sales = spark.table(
    f"{schema}.silver_sales_transactions"
)

products = spark.table(
    f"{schema}.silver_product_master"
)

display(existing_sales.limit(10))

print(existing_sales.count())

# COMMAND ----------

def bucket(column, salt, size):
    return F.pmod(
        F.xxhash64(F.col(column), F.lit(salt)),
        F.lit(size)
    )

new_sales = (
    spark.range(100001, 110001)
    .withColumnRenamed("id", "transaction_id")

    .withColumn(
        "store_id",
        bucket("transaction_id", "store", 50) + 1
    )

    .withColumn(
        "product_id",
        bucket("transaction_id", "product", 500) + 1
    )

    .withColumn(
        "customer_id",
        bucket("transaction_id", "customer", 10000) + 1
    )

    .withColumn(
        "quantity",
        (bucket("transaction_id", "quantity", 5) + 1)
        .cast("int")
    )

    .withColumn(
        "transaction_date",
        F.lit("2026-12-01").cast("date")
    )

    .join(
        products.select("product_id", "unit_price"),
        "product_id",
        "inner"
    )

    .withColumn(
        "updated_at",
        F.lit("2026-12-01 10:00:00").cast("timestamp")
    )
)

display(new_sales.limit(10))

# COMMAND ----------

updated_sales = (
    existing_sales
    .filter(F.col("transaction_id").between(1, 500))

    .select(
        "transaction_id",
        "store_id",
        "product_id",
        "customer_id",
        "quantity",
        "transaction_date",
        "unit_price"
    )

    .withColumn(
        "quantity",
        F.col("quantity") + 1
    )

    .withColumn(
        "updated_at",
        F.lit("2026-12-01 11:00:00").cast("timestamp")
    )
)

display(updated_sales.limit(10))

# COMMAND ----------

duplicate_sales = (
    new_sales
    .filter(
        F.col("transaction_id").between(100001, 100100)
    )

    .withColumn(
        "updated_at",
        F.lit("2026-12-01 09:00:00").cast("timestamp")
    )
)

display(duplicate_sales.limit(10))

# COMMAND ----------

invalid_sales = (
    new_sales
    .filter(
        F.col("transaction_id").between(100001, 100050)
    )

    .withColumn(
        "transaction_id",
        F.col("transaction_id") + 10000
    )

    .withColumn(
        "store_id",
        F.lit(999).cast("bigint")
    )
)

display(invalid_sales.limit(10))

# COMMAND ----------

incremental_batch = (
    new_sales
    .unionByName(updated_sales)
    .unionByName(duplicate_sales)
    .unionByName(invalid_sales)
)

display(incremental_batch.limit(10))

# COMMAND ----------

validation = [
    ("New Transactions", new_sales.count()),
    ("Updated Transactions", updated_sales.count()),
    ("Duplicate Transactions", duplicate_sales.count()),
    ("Invalid Transactions", invalid_sales.count()),
    ("Total Incoming Records", incremental_batch.count()),
    (
        "Distinct Transaction IDs",
        incremental_batch.select("transaction_id")
        .distinct().count()
    )
]

display(
    spark.createDataFrame(
        validation,
        ["record_type", "record_count"]
    )
)

# COMMAND ----------

raw_path = "/Volumes/workspace/retail_lakehouse/raw_files"

batch_path = f"{raw_path}/sales_incremental_20261201"

incremental_batch.write \
    .mode("overwrite") \
    .option("header", "true") \
    .csv(batch_path)

# COMMAND ----------

bronze_incremental = (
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

bronze_incremental.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(
        f"{schema}.bronze_sales_incremental_20261201"
    )

print(bronze_incremental.count())

# COMMAND ----------

incoming = (
    spark.table(
        f"{schema}.bronze_sales_incremental_20261201"
    )
    .selectExpr(
        "try_cast(transaction_id AS BIGINT) AS transaction_id",
        "try_cast(store_id AS BIGINT) AS store_id",
        "try_cast(product_id AS BIGINT) AS product_id",
        "try_cast(customer_id AS BIGINT) AS customer_id",
        "try_cast(quantity AS INT) AS quantity",
        "try_cast(unit_price AS DECIMAL(12,2)) AS unit_price",
        "try_cast(transaction_date AS DATE) AS transaction_date",
        "try_cast(updated_at AS TIMESTAMP) AS updated_at",
        "source_file",
        "ingestion_timestamp"
    )
    .withColumn(
        "sales_amount",
        (F.col("quantity") * F.col("unit_price"))
        .cast("decimal(14,2)")
    )
)

# COMMAND ----------

window_spec = (
    Window.partitionBy("transaction_id")
    .orderBy(F.col("updated_at").desc())
)

deduplicated = (
    incoming
    .withColumn(
        "rn",
        F.row_number().over(window_spec)
    )
    .filter(F.col("rn") == 1)
    .drop("rn")
)

print("Before:", incoming.count())
print("After:", deduplicated.count())

# COMMAND ----------

stores = spark.table(
    f"{schema}.silver_store_master"
)

products = spark.table(
    f"{schema}.silver_product_master"
)

customers = spark.table(
    f"{schema}.silver_customer_master"
)

validated = (
    deduplicated
    .join(
        stores.select("store_id")
        .withColumn("valid_store", F.lit(1)),
        "store_id",
        "left"
    )
    .join(
        products.select("product_id")
        .withColumn("valid_product", F.lit(1)),
        "product_id",
        "left"
    )
    .join(
        customers.select("customer_id")
        .withColumn("valid_customer", F.lit(1)),
        "customer_id",
        "left"
    )
    .withColumn(
        "reject_reason",
        F.when(
            F.col("transaction_id").isNull(),
            "INVALID_TRANSACTION_ID"
        )
        .when(
            F.col("valid_store").isNull(),
            "INVALID_STORE"
        )
        .when(
            F.col("valid_product").isNull(),
            "INVALID_PRODUCT"
        )
        .when(
            F.col("valid_customer").isNull(),
            "INVALID_CUSTOMER"
        )
        .when(
            F.col("quantity").isNull() |
            (F.col("quantity") <= 0),
            "INVALID_QUANTITY"
        )
        .when(
            F.col("unit_price").isNull() |
            (F.col("unit_price") <= 0),
            "INVALID_PRICE"
        )
        .when(
            F.col("transaction_date").isNull(),
            "INVALID_DATE"
        )
        .when(
            F.col("updated_at").isNull(),
            "INVALID_UPDATE_TIMESTAMP"
        )
    )
)

# COMMAND ----------

valid_incremental = (
    validated
    .filter(F.col("reject_reason").isNull())
    .drop(
        "valid_store",
        "valid_product",
        "valid_customer",
        "reject_reason"
    )
)

rejected_incremental = validated.filter(
    F.col("reject_reason").isNotNull()
)

rejected_incremental.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(
        f"{schema}.silver_sales_quarantine_20261201"
    )

print("Valid records:", valid_incremental.count())
print("Rejected records:", rejected_incremental.count())

# COMMAND ----------

display(
    rejected_incremental
    .groupBy("reject_reason")
    .count()
)

# COMMAND ----------

target_table = f"{schema}.silver_sales_transactions"

if "updated_at" not in spark.table(target_table).columns:

    spark.sql(f"""
        ALTER TABLE {target_table}
        ADD COLUMNS (updated_at TIMESTAMP)
    """)

# COMMAND ----------

valid_incremental.createOrReplaceTempView(
    "incremental_sales_source"
)

# COMMAND ----------

merge_query = f"""
MERGE INTO {target_table} AS target

USING incremental_sales_source AS source

ON target.transaction_id = source.transaction_id

WHEN MATCHED AND (
    target.updated_at IS NULL
    OR source.updated_at > target.updated_at
)

THEN UPDATE SET
    target.store_id = source.store_id,
    target.product_id = source.product_id,
    target.customer_id = source.customer_id,
    target.quantity = source.quantity,
    target.unit_price = source.unit_price,
    target.transaction_date = source.transaction_date,
    target.sales_amount = source.sales_amount,
    target.source_file = source.source_file,
    target.ingestion_timestamp = source.ingestion_timestamp,
    target.updated_at = source.updated_at

WHEN NOT MATCHED

THEN INSERT (
    transaction_id,
    store_id,
    product_id,
    customer_id,
    quantity,
    unit_price,
    transaction_date,
    sales_amount,
    source_file,
    ingestion_timestamp,
    updated_at
)

VALUES (
    source.transaction_id,
    source.store_id,
    source.product_id,
    source.customer_id,
    source.quantity,
    source.unit_price,
    source.transaction_date,
    source.sales_amount,
    source.source_file,
    source.ingestion_timestamp,
    source.updated_at
)
"""

display(spark.sql(merge_query))

# COMMAND ----------

final_sales = spark.table(target_table)

validation = [
    ("Total Records", final_sales.count()),

    (
        "Distinct Transactions",
        final_sales.select("transaction_id").distinct().count()
    ),

    (
        "New Transactions",
        final_sales.filter(
            F.col("transaction_id").between(100001, 110000)
        ).count()
    ),

    (
        "Updated Transactions",
        final_sales.filter(
            F.col("updated_at") ==
            F.lit("2026-12-01 11:00:00").cast("timestamp")
        ).count()
    ),

    (
        "Invalid Store Records",
        final_sales.filter(
            F.col("store_id") == 999
        ).count()
    )
]

display(
    spark.createDataFrame(
        validation,
        ["metric", "record_count"]
    )
)

# COMMAND ----------

display(spark.sql(merge_query))