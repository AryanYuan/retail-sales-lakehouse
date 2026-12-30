# Databricks notebook source
spark.sql("""
SELECT current_catalog(), current_schema()
""").show()

# COMMAND ----------

from pyspark.sql import functions as F

stores = (
    spark.range(1, 51)
    .withColumnRenamed("id", "store_id")
    .withColumn(
        "store_name",
        F.concat(F.lit("Retail Store "), F.col("store_id"))
    )
    .withColumn(
        "region",
        F.element_at(
            F.array(
                F.lit("North"),
                F.lit("South"),
                F.lit("East"),
                F.lit("West")
            ),
            ((F.col("store_id") - 1) % 4 + 1).cast("int")
        )
    )
)

display(stores)

# COMMAND ----------

stores.count()

# COMMAND ----------

spark.sql("""
CREATE SCHEMA IF NOT EXISTS workspace.retail_lakehouse
""")

spark.sql("""
CREATE VOLUME IF NOT EXISTS
workspace.retail_lakehouse.raw_files
""")

# COMMAND ----------

raw_path = "/Volumes/workspace/retail_lakehouse/raw_files"

# COMMAND ----------

stores.coalesce(1).write \
    .mode("overwrite") \
    .option("header", "true") \
    .csv(f"{raw_path}/store_master")

# COMMAND ----------

products = (
    spark.range(1, 501)
    .withColumnRenamed("id", "product_id")
    .withColumn(
        "product_name",
        F.concat(F.lit("Product "), F.col("product_id"))
    )
    .withColumn(
        "category",
        F.element_at(
            F.array(
                F.lit("Mobile"),
                F.lit("Laptop"),
                F.lit("Television"),
                F.lit("Accessories"),
                F.lit("Home Appliances")
            ),
            ((F.col("product_id") - 1) % 5 + 1).cast("int")
        )
    )
    .withColumn(
        "unit_price",
        (500 + F.col("product_id") * 150).cast("decimal(12,2)")
    )
)

display(products.limit(10))

# COMMAND ----------

products.coalesce(1).write \
    .mode("overwrite") \
    .option("header", "true") \
    .csv(f"{raw_path}/product_master")

# COMMAND ----------

customers = (
    spark.range(1, 10001)
    .withColumnRenamed("id", "customer_id")
    .withColumn(
        "customer_name",
        F.concat(F.lit("Customer "), F.col("customer_id"))
    )
    .withColumn(
        "customer_type",
        F.when(
            F.col("customer_id") % 5 == 0,
            "Premium"
        ).otherwise("Regular")
    )
)

display(customers.limit(10))

# COMMAND ----------

customers.coalesce(1).write \
    .mode("overwrite") \
    .option("header", "true") \
    .csv(f"{raw_path}/customer_master")

# COMMAND ----------

def bucket(column, salt, size):
    return F.pmod(
        F.xxhash64(F.col(column), F.lit(salt)),
        F.lit(size)
    )

sales = (
    spark.range(1, 100001)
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
        bucket("transaction_id", "quantity", 5) + 1
    )
    .withColumn(
        "transaction_date",
        F.date_add(
            F.lit("2026-11-01").cast("date"),
            bucket("transaction_id", "date", 30).cast("int")
        )
    )
    .join(
        products.select("product_id", "unit_price"),
        "product_id",
        "inner"
    )
)

display(sales.limit(10))

# COMMAND ----------

sales.write \
    .mode("overwrite") \
    .option("header", "true") \
    .csv(f"{raw_path}/sales_transactions")

# COMMAND ----------

validation = [
    ("Store Master", stores.count()),
    ("Product Master", products.count()),
    ("Customer Master", customers.count()),
    ("Sales Transactions", sales.count())
]

display(
    spark.createDataFrame(
        validation,
        ["dataset", "record_count"]
    )
)