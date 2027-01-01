from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *

RAW = "abfss://raw@azdbhs.dfs.core.windows.net/rideshare/payments"
BRONZE = "rideshare.bronze.payments"

schema = """
    payment_id BIGINT, trip_id BIGINT, payment_method STRING,
    payment_amount DECIMAL(10,2), payment_status STRING,
    created_datetime TIMESTAMP, updated_datetime TIMESTAMP
"""

@dp.table(name="rideshare.bronze.payments",
          comment="Raw payments data from CSV Files"
          )
def payments_bronze():
    return (
        spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .option("cloudFiles.inferColumnTypes", "true")
            .option("cloudFiles.schemaHints", schema)
            .option("rescuedDataColumn", "_rescued_data")
            .load("abfss://raw@azdbhs.dfs.core.windows.net/rideshare/payments")
            .withColumn("ingested_at", current_timestamp())
            .withColumn("source_file", col("_metadata.file_path"))

    )

