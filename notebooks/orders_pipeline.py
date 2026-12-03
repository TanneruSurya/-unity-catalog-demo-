# Databricks notebook source
# MAGIC %md
# MAGIC # Unity Catalog Demo: Online Store Orders
# MAGIC A real-world style data flow using **Unity Catalog**:
# MAGIC
# MAGIC ```
# MAGIC CSV file (volume)  →  bronze.orders_raw  →  silver.orders  →  gold.city_sales / gold.category_sales / gold.daily_sales
# MAGIC ```
# MAGIC
# MAGIC | Layer | Table | What it holds |
# MAGIC |---|---|---|
# MAGIC | Bronze | `practice_dev.bronze.orders_raw` | Raw CSV data, exactly as received |
# MAGIC | Silver | `practice_dev.silver.orders` | Cleaned: no duplicates, fixed city names, valid numbers |
# MAGIC | Gold | `practice_dev.gold.*` | Final reports for managers |

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "practice_dev"
SOURCE_PATH = f"/Volumes/{CATALOG}/bronze/raw_files/orders/"

spark.sql(f"USE CATALOG {CATALOG}")

# COMMAND ----------

# MAGIC %md ## 1. Bronze: load the raw file as-is
# MAGIC Everything is read as text (no changes). We only add *where* and *when* the data came from.

# COMMAND ----------

bronze = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)          # keep raw values as text
    .csv(SOURCE_PATH)
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_loaded_at", F.current_timestamp())
)

bronze.write.mode("overwrite").option("overwriteSchema", True).saveAsTable("bronze.orders_raw")
spark.sql("COMMENT ON TABLE bronze.orders_raw IS 'Raw orders from CSV files in bronze.raw_files volume. Not cleaned.'")

display(spark.table("bronze.orders_raw"))

# COMMAND ----------

# MAGIC %md ## 2. Silver: clean the data
# MAGIC Real-world problems in the raw file and how we fix them:
# MAGIC - **Duplicate orders** (order 1002 appears twice) → remove duplicates
# MAGIC - **Messy city names** (`bangalore`, `HYDERABAD`, `" Mumbai "`) → trim spaces + proper case
# MAGIC - **Bad price** (`abc`) → row removed
# MAGIC - **Missing date** → row removed
# MAGIC - **Missing customer name** → filled with `Unknown`

# COMMAND ----------

typed = (
    spark.table("bronze.orders_raw")
    .select(
        F.expr("try_cast(order_id AS INT)").alias("order_id"),
        F.coalesce(F.nullif(F.trim("customer_name"), F.lit("")), F.lit("Unknown")).alias("customer_name"),
        F.initcap(F.trim("city")).alias("city"),
        F.trim("product").alias("product"),
        F.initcap(F.trim("category")).alias("category"),
        F.expr("try_cast(quantity AS INT)").alias("quantity"),
        F.expr("try_cast(unit_price AS DECIMAL(10,2))").alias("unit_price"),
        F.expr("try_cast(order_date AS DATE)").alias("order_date"),
        F.upper(F.trim("status")).alias("status"),
    )
)

silver = (
    typed
    .filter(F.col("order_id").isNotNull() & F.col("unit_price").isNotNull()
            & F.col("quantity").isNotNull() & F.col("order_date").isNotNull())
    .dropDuplicates(["order_id"])
    .withColumn("total_amount", F.col("quantity") * F.col("unit_price"))
)

silver.write.mode("overwrite").option("overwriteSchema", True).saveAsTable("silver.orders")
spark.sql("COMMENT ON TABLE silver.orders IS 'Cleaned orders: de-duplicated, valid prices and dates, standard city names.'")

print("Bronze rows:", spark.table("bronze.orders_raw").count())
print("Silver rows:", spark.table("silver.orders").count())
display(spark.table("silver.orders").orderBy("order_id"))

# COMMAND ----------

# MAGIC %md ## 3. Gold: business reports
# MAGIC Only **completed sales** count (DELIVERED or SHIPPED); CANCELLED and RETURNED are left out.

# COMMAND ----------

sales = spark.table("silver.orders").filter(F.col("status").isin("DELIVERED", "SHIPPED"))

# Revenue per city
(sales.groupBy("city")
      .agg(F.count("*").alias("orders"), F.sum("total_amount").alias("revenue"))
      .orderBy(F.desc("revenue"))
      .write.mode("overwrite").option("overwriteSchema", True).saveAsTable("gold.city_sales"))

# Revenue per category
(sales.groupBy("category")
      .agg(F.count("*").alias("orders"), F.sum("quantity").alias("items_sold"),
           F.sum("total_amount").alias("revenue"))
      .orderBy(F.desc("revenue"))
      .write.mode("overwrite").option("overwriteSchema", True).saveAsTable("gold.category_sales"))

# Revenue per day
(sales.groupBy("order_date")
      .agg(F.count("*").alias("orders"), F.sum("total_amount").alias("revenue"))
      .orderBy("order_date")
      .write.mode("overwrite").option("overwriteSchema", True).saveAsTable("gold.daily_sales"))

spark.sql("COMMENT ON TABLE gold.city_sales IS 'Revenue and order count per city (delivered + shipped only).'")
spark.sql("COMMENT ON TABLE gold.category_sales IS 'Revenue, items sold and orders per product category.'")
spark.sql("COMMENT ON TABLE gold.daily_sales IS 'Revenue and order count per day.'")

display(spark.table("gold.city_sales"))

# COMMAND ----------

display(spark.table("gold.category_sales"))

# COMMAND ----------

display(spark.table("gold.daily_sales"))

# COMMAND ----------

# MAGIC %md ## 4. Query with SQL (what an analyst would do)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT city, revenue
# MAGIC FROM practice_dev.gold.city_sales
# MAGIC WHERE revenue > 10000
# MAGIC ORDER BY revenue DESC

# COMMAND ----------

# MAGIC %md ## 5. Permissions (how a company would share this)
# MAGIC In a company, access is given to **groups**. Example (change the group names to real ones before running):
# MAGIC ```sql
# MAGIC -- Analysts: read only the gold reports
# MAGIC GRANT USE CATALOG ON CATALOG practice_dev TO `analysts`;
# MAGIC GRANT USE SCHEMA  ON SCHEMA  practice_dev.gold TO `analysts`;
# MAGIC GRANT SELECT      ON SCHEMA  practice_dev.gold TO `analysts`;
# MAGIC
# MAGIC -- Data engineers: read and write everything
# MAGIC GRANT ALL PRIVILEGES ON CATALOG practice_dev TO `data_engineers`;
# MAGIC ```

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW GRANTS ON SCHEMA practice_dev.gold

# COMMAND ----------

import json
dbutils.notebook.exit(json.dumps({
    t: spark.table(t).count()
    for t in ["bronze.orders_raw", "silver.orders", "gold.city_sales", "gold.category_sales", "gold.daily_sales"]
}))
