from pyspark import pipelines as dp
from pyspark.sql.types import *
from pyspark.sql.functions import *

RAW = "abfss://raw@azdbhs.dfs.core.windows.net/rideshare"
BRONZE = "rideshare.bronze"

SOURCE = {
  
    "customers": """
        customer_id BIGINT, customer_name STRING, email STRING, phone STRING,
        city STRING, rating DOUBLE,
        created_datetime TIMESTAMP, updated_datetime TIMESTAMP
    """,
    "drivers": """
        driver_id BIGINT, driver_name STRING, city STRING,
        license_number STRING, driver_rating DOUBLE,
        created_datetime TIMESTAMP, updated_datetime TIMESTAMP
    """,
    "vehicles": """
        vehicle_id BIGINT, driver_id BIGINT, vehicle_model STRING,
        vehicle_year INT, license_plate STRING,
        created_datetime TIMESTAMP, updated_datetime TIMESTAMP
    """,
}

def create_bronze_table(name, schema):

    @dp.table(name=f"{BRONZE}.{name}", 
              comment=f"Raw rideshare {name} from CSV files")
    def bronze_tables():
        return (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .option("cloudFiles.inferColumnTypes", "true")
            .option("cloudFiles.schemaHints", schema)
            .option("rescuedDataColumn", "_rescued_data")
            .load(f"{RAW}/{name}")
            .withColumn("ingested_at", current_timestamp())
            .withColumn("source_file", col("_metadata.file_path"))
        )

for name, schema in SOURCE.items():
    create_bronze_table(name,schema)
