# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

schema = "workspace.retail_lakehouse"

# COMMAND ----------

silver_stores = (
    spark.table(f"{schema}.bronze_store_master")
    .selectExpr(
        "try_cast(store_id AS BIGINT) AS store_id",
        "nullif(trim(store_name), '') AS store_name",
        "upper(nullif(trim(region), '')) AS region"
    )
)

display(silver_stores.limit(10))

# COMMAND ----------

silver_products = (
    spark.table(f"{schema}.bronze_product_master")
    .selectExpr(
        "try_cast(product_id AS BIGINT) AS product_id",
        "nullif(trim(product_name), '') AS product_name",
        "upper(nullif(trim(category), '')) AS category",
        "try_cast(unit_price AS DECIMAL(12,2)) AS unit_price"
    )
)

display(silver_products.limit(10))

# COMMAND ----------

silver_customers = (
    spark.table(f"{schema}.bronze_customer_master")
    .selectExpr(
        "try_cast(customer_id AS BIGINT) AS customer_id",
        "nullif(trim(customer_name), '') AS customer_name",
        "upper(nullif(trim(customer_type), '')) AS customer_type"
    )
)

display(silver_customers.limit(10))

# COMMAND ----------

masters = [
    (silver_stores, "silver_store_master", "store_id"),
    (silver_products, "silver_product_master", "product_id"),
    (silver_customers, "silver_customer_master", "customer_id")
]

for df, table_name, key in masters:

    total = df.count()

    distinct_keys = df.select(key).distinct().count()

    null_keys = df.filter(F.col(key).isNull()).count()

    assert null_keys == 0, f"Null keys in {table_name}"
    assert total == distinct_keys, f"Duplicate keys in {table_name}"

    df.write \
        .format("delta") \
        .mode("overwrite") \
        .saveAsTable(f"{schema}.{table_name}")

    print(f"{table_name}: {total} records validated")

# COMMAND ----------

silver_sales = (
    spark.table(f"{schema}.bronze_sales_transactions")
    .selectExpr(
        "try_cast(transaction_id AS BIGINT) AS transaction_id",
        "try_cast(store_id AS BIGINT) AS store_id",
        "try_cast(product_id AS BIGINT) AS product_id",
        "try_cast(customer_id AS BIGINT) AS customer_id",
        "try_cast(quantity AS INT) AS quantity",
        "try_cast(unit_price AS DECIMAL(12,2)) AS unit_price",
        "try_cast(transaction_date AS DATE) AS transaction_date",
        "source_file",
        "ingestion_timestamp"
    )
    .withColumn(
        "sales_amount",
        (F.col("quantity") * F.col("unit_price"))
        .cast("decimal(14,2)")
    )
)

display(silver_sales.limit(10))

# COMMAND ----------

validated_sales = (
    silver_sales
    .join(
        silver_stores.select("store_id")
        .withColumn("valid_store", F.lit(1)),
        "store_id",
        "left"
    )
    .join(
        silver_products.select("product_id")
        .withColumn("valid_product", F.lit(1)),
        "product_id",
        "left"
    )
    .join(
        silver_customers.select("customer_id")
        .withColumn("valid_customer", F.lit(1)),
        "customer_id",
        "left"
    )
)

# COMMAND ----------

window = Window.partitionBy("transaction_id")

validated_sales = (
    validated_sales
    .withColumn(
        "duplicate_count",
        F.count("*").over(window)
    )
    .withColumn(
        "reject_reason",

        F.when(
            F.col("transaction_id").isNull(),
            "INVALID_TRANSACTION_ID"
        )
        .when(
            F.col("duplicate_count") > 1,
            "DUPLICATE_TRANSACTION"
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
    )
)

# COMMAND ----------

valid_sales = (
    validated_sales
    .filter(F.col("reject_reason").isNull())
    .drop(
        "valid_store",
        "valid_product",
        "valid_customer",
        "duplicate_count",
        "reject_reason"
    )
)

rejected_sales = validated_sales.filter(
    F.col("reject_reason").isNotNull()
)

# COMMAND ----------

valid_sales.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(
        f"{schema}.silver_sales_transactions"
    )

rejected_sales.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(
        f"{schema}.silver_sales_quarantine"
    )

# COMMAND ----------

bronze_count = spark.table(
    f"{schema}.bronze_sales_transactions"
).count()

silver_count = spark.table(
    f"{schema}.silver_sales_transactions"
).count()

rejected_count = spark.table(
    f"{schema}.silver_sales_quarantine"
).count()

display(
    spark.createDataFrame(
        [
            ("Bronze records", bronze_count),
            ("Silver valid records", silver_count),
            ("Rejected records", rejected_count),
            (
                "Reconciliation difference",
                bronze_count - silver_count - rejected_count
            )
        ],
        ["metric", "record_count"]
    )
)