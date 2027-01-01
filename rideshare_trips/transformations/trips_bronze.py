from pyspark import pipelines as dp
from pyspark.sql.types import *
from pyspark.sql.functions import *

RAW = "abfss://raw@azdbhs.dfs.core.windows.net/rideshare"
BRONZE = "rideshare.bronze"

schema = """
        trip_id BIGINT, customer_id BIGINT, driver_id BIGINT,
        pickup_datetime TIMESTAMP, dropoff_datetime TIMESTAMP,
        pickup_location STRING, dropoff_location STRING,
        distance_km DOUBLE, fare_amount DECIMAL(10,2), trip_status STRING,
        created_datetime TIMESTAMP, updated_datetime TIMESTAMP
    """

@dp.table(name=f"{BRONZE}.trips",
          comment="Raw rideshare trips from CSV files")
def trips_bronze():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaHints", schema)
        .option("rescuedDataColumn", "_rescued_data")
        .load(f"{RAW}/trips")
        .withColumn("ingested_at", current_timestamp())
        .withColumn("source_file", col("_metadata.file_path"))
    )