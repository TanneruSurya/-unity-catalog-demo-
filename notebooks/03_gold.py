# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold layer
# MAGIC **Input:** `practice_dev.silver.orders` (run `02_silver` first)
# MAGIC **Output:** 8 report tables in `practice_dev.gold`:
# MAGIC `kpi_summary`, `city_sales`, `category_sales`, `daily_sales`, `top_customers`, `product_ranking`, `order_status_summary`, `city_category_sales`
# MAGIC
# MAGIC Revenue counts **completed sales only** (DELIVERED or SHIPPED).

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
import json

CATALOG = "practice_dev"
spark.sql(f"USE CATALOG {CATALOG}")

def save(df, table, comment):
    df.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(table)
    spark.sql(f"COMMENT ON TABLE {table} IS '{comment}'")

# COMMAND ----------

orders = spark.table("silver.orders")
sales = orders.filter("is_completed_sale")

# --- KPI summary: one row with the key numbers ---
kpi = orders.agg(
    F.count("*").alias("total_orders"),
    F.sum(F.col("is_completed_sale").cast("int")).alias("completed_orders"),
    F.sum(F.when(F.col("is_completed_sale"), F.col("gross_amount"))).alias("total_revenue"),
    F.sum(F.when(F.col("is_completed_sale"), F.col("gst_amount"))).alias("total_gst"),
    F.countDistinct("customer_name").alias("customers"),
).withColumn("avg_order_value", F.round(F.col("total_revenue") / F.col("completed_orders"), 2)) \
 .withColumn("completion_rate_pct", F.round(F.col("completed_orders") * 100 / F.col("total_orders"), 1))
save(kpi, "gold.kpi_summary", "Key business numbers: revenue, orders, average order value, completion rate.")

# --- City sales ---
city = (sales.groupBy("city", "city_tier")
        .agg(F.count("*").alias("orders"),
             F.sum("gross_amount").alias("revenue"),
             F.round(F.avg("gross_amount"), 2).alias("avg_order_value"))
        .orderBy(F.desc("revenue")))
save(city, "gold.city_sales", "Revenue, orders and average order value per city (completed sales).")

# --- Category sales with % share of total revenue ---
total_rev = Window.partitionBy()
category = (sales.groupBy("category")
            .agg(F.count("*").alias("orders"),
                 F.sum("quantity").alias("items_sold"),
                 F.sum("gross_amount").alias("revenue"))
            .withColumn("revenue_share_pct", F.round(F.col("revenue") * 100 / F.sum("revenue").over(total_rev), 1))
            .orderBy(F.desc("revenue")))
save(category, "gold.category_sales", "Revenue, items sold and % share per product category.")

# --- Daily sales with running total ---
by_day = Window.orderBy("order_date").rowsBetween(Window.unboundedPreceding, Window.currentRow)
daily = (sales.groupBy("order_date", "day_name")
         .agg(F.count("*").alias("orders"), F.sum("gross_amount").alias("revenue"))
         .withColumn("running_revenue", F.sum("revenue").over(by_day))
         .orderBy("order_date"))
save(daily, "gold.daily_sales", "Revenue per day with running total.")

# --- Top customers ---
top_customers = (sales.groupBy("customer_name", "city")
                 .agg(F.count("*").alias("orders"), F.sum("gross_amount").alias("total_spent"))
                 .withColumn("rank", F.dense_rank().over(Window.orderBy(F.desc("total_spent"))))
                 .withColumn("customer_segment",
                             F.when(F.col("total_spent") >= 20000, "Premium")
                              .when(F.col("total_spent") >= 3000, "Regular")
                              .otherwise("Budget"))
                 .orderBy("rank"))
save(top_customers, "gold.top_customers", "Customers ranked by total spend, with segment.")

# --- Best products inside each category ---
in_category = Window.partitionBy("category").orderBy(F.desc("revenue"))
products = (sales.groupBy("category", "product")
            .agg(F.sum("quantity").alias("units_sold"), F.sum("gross_amount").alias("revenue"))
            .withColumn("rank_in_category", F.rank().over(in_category))
            .orderBy("category", "rank_in_category"))
save(products, "gold.product_ranking", "Products ranked by revenue within each category.")

# --- Order status summary ---
status = (orders.groupBy("status")
          .agg(F.count("*").alias("orders"), F.sum("gross_amount").alias("order_value"))
          .withColumn("pct_of_orders", F.round(F.col("orders") * 100 / F.sum("orders").over(Window.partitionBy()), 1))
          .orderBy(F.desc("orders")))
save(status, "gold.order_status_summary", "Order count, value and % per status (delivered, cancelled, returned...).")

# --- NEW: Sales per city and category (what each city buys) ---
in_city = Window.partitionBy("city")
city_category = (sales.groupBy("city", "category")
                 .agg(F.count("*").alias("orders"),
                      F.sum("quantity").alias("items_sold"),
                      F.sum("gross_amount").alias("revenue"))
                 .withColumn("share_of_city_revenue_pct",
                             F.round(F.col("revenue") * 100 / F.sum("revenue").over(in_city), 1))
                 .withColumn("rank_in_city", F.rank().over(in_city.orderBy(F.desc("revenue"))))
                 .orderBy("city", "rank_in_city"))
save(city_category, "gold.city_category_sales", "Revenue, items sold and % of city revenue for each city and category.")

# COMMAND ----------

display(spark.table("gold.kpi_summary"))

# COMMAND ----------

display(spark.table("gold.city_sales"))

# COMMAND ----------

display(spark.table("gold.category_sales"))

# COMMAND ----------

display(spark.table("gold.daily_sales"))

# COMMAND ----------

display(spark.table("gold.top_customers"))

# COMMAND ----------

display(spark.table("gold.product_ranking"))

# COMMAND ----------

display(spark.table("gold.order_status_summary"))

# COMMAND ----------

display(spark.table("gold.city_category_sales"))

# COMMAND ----------

tables = ["gold.kpi_summary", "gold.city_sales", "gold.category_sales", "gold.daily_sales",
          "gold.top_customers", "gold.product_ranking", "gold.order_status_summary",
          "gold.city_category_sales"]
dbutils.notebook.exit(json.dumps({t: spark.table(t).count() for t in tables}))
