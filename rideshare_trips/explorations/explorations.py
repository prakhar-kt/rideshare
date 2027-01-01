# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total, COUNT(_rescued_data) AS rescued
# MAGIC FROM rideshare.bronze.trips;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare.bronze.trips LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare.silver.customers;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare.silver.payments;

# COMMAND ----------


