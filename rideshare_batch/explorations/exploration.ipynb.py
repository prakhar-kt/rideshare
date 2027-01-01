# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
base = "abfss://raw@azdbhs.dfs.core.windows.net/rideshare"

# COMMAND ----------

folders = dbutils.fs.ls(base)

# COMMAND ----------

for folder in folders:
    folder_name = folder.name
    print(folder.name)
    df = (
        spark.read.format("csv")
            .option("header", "true")
            .option("inferSchema", "true")
            .load((f"{base}/{folder_name}"))
    )
    print(f"row_count: {df.count()}")
    print(f"schema: {df.schema}")

    df.show(3, truncate=False)

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE rideshare.bronze.customers;
# MAGIC DROP TABLE rideshare.bronze.payments;
# MAGIC DROP TABLE rideshare.bronze.drivers;
# MAGIC DROP TABLE rideshare.bronze.trips;
# MAGIC DROP TABLE rideshare.bronze.vehicles;

# COMMAND ----------


