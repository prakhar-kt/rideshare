from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql import Window

@dp.materialized_view(
    name="rideshare.gold.drivers_dim",
    comment="Drivers dim table, with history, one row per version"
)
def dim_drivers():
    versions = Window.partitionBy("driver_id").orderBy("_START_AT")
    is_first_version = row_number().over(versions) == 1

    return (
        spark.read.table("rideshare.silver.drivers")
            .withColumn(
                "valid_from", when(is_first_version, least("created_at", "_START_AT"))
                                  .otherwise("_START_AT")
            )
            .withColumn(
                "valid_to", coalesce(col("_END_AT"), lit("9999-12-31").cast(timestamp))
            )
            .withColumn(
                is_current, col("_END_AT").isNull()
            )
            .select(
                "driver_id",
                col("city").alias("driver_city"),
                "driver_rating",
                "license_number",
                "valid_from",
                "valid_to",
                "is_current",
            )
    )