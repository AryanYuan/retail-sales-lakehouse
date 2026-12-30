# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("batch_id", "20261201")

batch_id = dbutils.widgets.get("batch_id")

schema = "workspace.retail_lakehouse"

bronze_table = f"{schema}.bronze_sales_incremental_{batch_id}"

quarantine_table = f"{schema}.silver_sales_quarantine_{batch_id}"

target_table = f"{schema}.silver_sales_transactions"

# COMMAND ----------

incoming = (
    spark.table(bronze_table)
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
    .saveAsTable(quarantine_table)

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