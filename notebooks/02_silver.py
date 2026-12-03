# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver layer
# MAGIC **Input:** `practice_dev.bronze.orders_raw` (run `01_bronze` first)
# MAGIC **Output:** `practice_dev.silver.orders` (clean rows) and `practice_dev.silver.orders_rejected` (bad rows + reason)
# MAGIC **Next:** run `03_gold`.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
import json

CATALOG = "practice_dev"
spark.sql(f"USE CATALOG {CATALOG}")

def save(df, table, comment):
    df.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(table)
    spark.sql(f"COMMENT ON TABLE {table} IS '{comment}'")

GST_RATE = 0.18
METRO_CITIES = ["Mumbai", "Delhi", "Bangalore", "Chennai", "Hyderabad", "Kolkata"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clean, check and enrich
# MAGIC
# MAGIC **Step A: fix types and text**
# MAGIC - Text → numbers and dates (`try_cast`: bad values become empty instead of crashing)
# MAGIC - City names: trim spaces + proper case (`" Mumbai "`, `HYDERABAD` → `Mumbai`, `Hyderabad`)
# MAGIC - Missing customer name → `Unknown`
# MAGIC
# MAGIC **Step B: data quality check**: every bad row gets a **reason** and goes to `silver.orders_rejected`
# MAGIC (in real companies bad data is kept aside, never silently deleted)

# COMMAND ----------

raw = spark.table("bronze.orders_raw")

typed = raw.select(
    F.expr("try_cast(order_id AS INT)").alias("order_id"),
    F.coalesce(F.nullif(F.trim("customer_name"), F.lit("")), F.lit("Unknown")).alias("customer_name"),
    F.initcap(F.trim("city")).alias("city"),
    F.trim("product").alias("product"),
    F.initcap(F.trim("category")).alias("category"),
    F.expr("try_cast(quantity AS INT)").alias("quantity"),
    F.expr("try_cast(unit_price AS DECIMAL(10,2))").alias("unit_price"),
    F.expr("try_cast(order_date AS DATE)").alias("order_date"),
    F.upper(F.trim("status")).alias("status"),
    F.col("unit_price").alias("raw_unit_price"),
    F.col("order_date").alias("raw_order_date"),
    "_source_file",
)

dup_window = Window.partitionBy("order_id").orderBy(F.lit(1))
checked = (
    typed
    .withColumn("_copy_no", F.row_number().over(dup_window))
    .withColumn(
        "reject_reason",
        F.when(F.col("order_id").isNull(), "Missing or invalid order_id")
         .when(F.col("unit_price").isNull(), F.concat(F.lit("Invalid price: "), F.coalesce("raw_unit_price", F.lit("(blank)"))))
         .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), "Invalid quantity")
         .when(F.col("order_date").isNull(), "Missing order date")
         .when(F.col("_copy_no") > 1, "Duplicate order")
    )
)

rejected = (
    checked.filter(F.col("reject_reason").isNotNull())
    .select("order_id", "customer_name", "city", "product", "raw_unit_price", "raw_order_date",
            "reject_reason", "_source_file")
    .withColumn("_rejected_at", F.current_timestamp())
)
save(rejected, "silver.orders_rejected", "Rows that failed data quality checks, with the reason.")
display(spark.table("silver.orders_rejected"))

# COMMAND ----------

# MAGIC %md
# MAGIC **Step C: enrich good rows with useful columns**
# MAGIC
# MAGIC | New column | Meaning |
# MAGIC |---|---|
# MAGIC | `gross_amount` | quantity × unit_price |
# MAGIC | `gst_amount` | 18% GST included in the price |
# MAGIC | `net_amount` | amount without GST |
# MAGIC | `order_month`, `day_name`, `is_weekend` | for time-based reports |
# MAGIC | `price_band` | Low (< ₹1,000), Medium (< ₹10,000), High |
# MAGIC | `city_tier` | Metro or Tier-2 city |
# MAGIC | `is_completed_sale` | true for DELIVERED / SHIPPED |

# COMMAND ----------

gross = F.col("quantity") * F.col("unit_price")

silver = (
    checked.filter(F.col("reject_reason").isNull())
    .withColumn("gross_amount", gross.cast("decimal(12,2)"))
    .withColumn("gst_amount", F.round(gross * GST_RATE / (1 + GST_RATE), 2).cast("decimal(12,2)"))
    .withColumn("net_amount", (F.col("gross_amount") - F.col("gst_amount")).cast("decimal(12,2)"))
    .withColumn("order_month", F.date_format("order_date", "yyyy-MM"))
    .withColumn("day_name", F.date_format("order_date", "EEEE"))
    .withColumn("is_weekend", F.dayofweek("order_date").isin(1, 7))
    .withColumn("price_band",
                F.when(F.col("unit_price") < 1000, "Low")
                 .when(F.col("unit_price") < 10000, "Medium")
                 .otherwise("High"))
    .withColumn("city_tier", F.when(F.col("city").isin(METRO_CITIES), "Metro").otherwise("Tier-2"))
    .withColumn("is_completed_sale", F.col("status").isin("DELIVERED", "SHIPPED"))
    .withColumn("_processed_at", F.current_timestamp())
    .drop("raw_unit_price", "raw_order_date", "_copy_no", "reject_reason")
)
save(silver, "silver.orders", "Clean, valid orders enriched with amounts, GST, date parts, price band and city tier.")

print("Bronze rows  :", spark.table("bronze.orders_raw").count())
print("Silver rows  :", spark.table("silver.orders").count())
print("Rejected rows:", spark.table("silver.orders_rejected").count())
display(spark.table("silver.orders").orderBy("order_id"))

# COMMAND ----------

dbutils.notebook.exit(json.dumps({t: spark.table(t).count() for t in ["silver.orders", "silver.orders_rejected"]}))
