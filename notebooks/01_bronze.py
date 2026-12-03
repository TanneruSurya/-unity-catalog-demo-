# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze layer
# MAGIC **Input:** CSV files in `/Volumes/practice_dev/bronze/raw_files/orders/`
# MAGIC **Output:** `practice_dev.bronze.orders_raw`
# MAGIC
# MAGIC Loads the raw file **exactly as received**: no cleaning. Only adds where and when the data came from.
# MAGIC **Next:** run `02_silver`.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
import json

CATALOG = "practice_dev"
spark.sql(f"USE CATALOG {CATALOG}")

def save(df, table, comment):
    df.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(table)
    spark.sql(f"COMMENT ON TABLE {table} IS '{comment}'")

SOURCE_PATH = f"/Volumes/{CATALOG}/bronze/raw_files/orders/"

# COMMAND ----------

bronze = (
    spark.read.option("header", True).option("inferSchema", False).csv(SOURCE_PATH)
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_loaded_at", F.current_timestamp())
)
save(bronze, "bronze.orders_raw", "Raw orders from CSV files in bronze.raw_files volume. Not cleaned.")
display(spark.table("bronze.orders_raw"))

# COMMAND ----------

dbutils.notebook.exit(json.dumps({"bronze.orders_raw": spark.table("bronze.orders_raw").count()}))
