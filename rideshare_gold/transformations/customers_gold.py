from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql import Window

SILVER = "rideshare.silver.customers"
GOLD = "rideshare.gold"

@dp.materialized_view(
    name="rideshare.gold.dim_customers",
    comment="Customers history, one row per version",
    cluster_by=["customer_id"]
)
def dim_customers():

    versions = Window.partitionBy("customer_id").orderBy("_START_AT")
    is_first_version = row_number().over(versions) == 1

    return (
        spark.read.table(SILVER)
            .withColumn(
                "valid_from", when(is_first_version, least("created_datetime", "_START_AT"))
                                .otherwise(col("_START_AT"))
            )
            .withColumn(
                "valid_to", coalesce(col("_END_AT"), lit("9999-12-31").cast("timestamp"))
            )
            .withColumn(
                "is_current", when(col("_END_AT").isNull())
            )
            .select(
                "customer_id",
                col("city").alias("customer_city"),
                col("rating").alias("customer_rating"),
                "valid_from",
                "valid_to",
                "is_current"
            )
    )
