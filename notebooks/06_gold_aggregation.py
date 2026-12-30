# Databricks notebook source
from pyspark.sql import functions as F

schema = "workspace.retail_lakehouse"

# COMMAND ----------

sales = spark.table(
    f"{schema}.silver_sales_transactions"
)

stores = spark.table(
    f"{schema}.silver_store_master"
)

products = spark.table(
    f"{schema}.silver_product_master"
)

customers = spark.table(
    f"{schema}.silver_customer_master"
)

# COMMAND ----------

enriched_sales = (
    sales
    .join(
        stores.select(
            "store_id",
            "store_name",
            "region"
        ),
        "store_id",
        "inner"
    )
    .join(
        products.select(
            "product_id",
            "product_name",
            "category"
        ),
        "product_id",
        "inner"
    )
    .join(
        customers.select(
            "customer_id",
            "customer_type"
        ),
        "customer_id",
        "inner"
    )
    .withColumn(
        "sales_month",
        F.trunc("transaction_date", "month")
    )
)

display(enriched_sales.limit(10))

assert enriched_sales.count() == sales.count()

# COMMAND ----------

daily_sales = (
    enriched_sales
    .groupBy("transaction_date")
    .agg(
        F.sum("sales_amount").alias("total_sales"),
        F.sum("quantity").alias("units_sold"),
        F.countDistinct("transaction_id")
        .alias("total_transactions"),
        F.countDistinct("customer_id")
        .alias("unique_customers"),
        F.countDistinct("store_id")
        .alias("active_stores")
    )
    .withColumn(
        "average_transaction_value",
        F.round(
            F.col("total_sales") /
            F.col("total_transactions"),
            2
        )
    )
)

display(
    daily_sales.orderBy("transaction_date")
)

# COMMAND ----------

store_sales = (
    enriched_sales
    .groupBy(
        "transaction_date",
        "store_id",
        "store_name",
        "region"
    )
    .agg(
        F.sum("sales_amount").alias("total_sales"),
        F.sum("quantity").alias("units_sold"),
        F.countDistinct("transaction_id")
        .alias("total_transactions"),
        F.countDistinct("customer_id")
        .alias("unique_customers")
    )
)

display(
    store_sales.orderBy(
        "transaction_date",
        "store_id"
    )
)

# COMMAND ----------

region_sales = (
    enriched_sales
    .groupBy(
        "sales_month",
        "region"
    )
    .agg(
        F.sum("sales_amount").alias("total_sales"),
        F.sum("quantity").alias("units_sold"),
        F.countDistinct("transaction_id")
        .alias("total_transactions"),
        F.countDistinct("store_id")
        .alias("active_stores"),
        F.countDistinct("customer_id")
        .alias("unique_customers")
    )
)

display(
    region_sales.orderBy(
        "sales_month",
        "region"
    )
)

# COMMAND ----------

product_sales = (
    enriched_sales
    .groupBy(
        "sales_month",
        "product_id",
        "product_name",
        "category"
    )
    .agg(
        F.sum("sales_amount").alias("total_sales"),
        F.sum("quantity").alias("units_sold"),
        F.countDistinct("transaction_id")
        .alias("total_transactions")
    )
)

display(
    product_sales.orderBy(
        F.col("total_sales").desc()
    )
)

# COMMAND ----------

gold_tables = {
    "gold_daily_sales": daily_sales,
    "gold_store_sales": store_sales,
    "gold_region_sales": region_sales,
    "gold_product_sales": product_sales
}

for table_name, df in gold_tables.items():

    df.write \
        .format("delta") \
        .mode("overwrite") \
        .saveAsTable(f"{schema}.{table_name}")

    print(f"Successfully created: {table_name}")

# COMMAND ----------

silver_metrics = (
    sales.agg(
        F.sum("sales_amount").alias("total_sales"),
        F.count("transaction_id")
        .alias("total_transactions")
    ).first()
)

validation = []

for table_name in gold_tables.keys():

    gold_metrics = (
        spark.table(f"{schema}.{table_name}")
        .agg(
            F.sum("total_sales").alias("total_sales"),
            F.sum("total_transactions")
            .alias("total_transactions")
        )
        .first()
    )

    sales_difference = (
        silver_metrics["total_sales"] -
        gold_metrics["total_sales"]
    )

    transaction_difference = (
        silver_metrics["total_transactions"] -
        gold_metrics["total_transactions"]
    )

    validation.append((
        table_name,
        silver_metrics["total_sales"],
        gold_metrics["total_sales"],
        sales_difference,
        gold_metrics["total_transactions"],
        transaction_difference,
        "PASS" if (
            sales_difference == 0 and
            transaction_difference == 0
        ) else "FAIL"
    ))

display(
    spark.createDataFrame(
        validation,
        [
            "table_name",
            "silver_sales",
            "gold_sales",
            "sales_difference",
            "gold_transactions",
            "transaction_difference",
            "status"
        ]
    )
)