from pyspark import pipelines as dp
from pyspark.sql.functions import row_number, when, least, coalesce, col, lit
from pyspark.sql import Window

@dp.materialized_view(
    name="rideshare.gold.dim_drivers",
    comment="Drivers dim table, with history, one row per version"
)
def dim_drivers():
    versions = Window.partitionBy("driver_id").orderBy("__START_AT")
    is_first_version = row_number().over(versions) == 1

    return (
        spark.read.table("rideshare.silver.drivers")
            .withColumn(
                "valid_from", when(is_first_version, least("created_datetime", "__START_AT"))
                                  .otherwise(col("__START_AT"))
            )
            .withColumn(
                "valid_to", coalesce(col("__END_AT"), lit("9999-12-31").cast("timestamp"))
            )
            .withColumn(
                "is_current", col("__END_AT").isNull()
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