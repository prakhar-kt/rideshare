from pyspark import pipelines as dp
from pyspark.sql.functions import row_number, when, least, col, coalesce, lit
from pyspark.sql import Window



@dp.materialized_view(
    name="rideshare.gold.dim_customers",
    comment="Customers history, one row per version",
    cluster_by=["customer_id"]
)
def dim_customers():

    versions = Window.partitionBy("customer_id").orderBy("__START_AT")
    is_first_version = row_number().over(versions) == 1

    return (
        spark.read.table("rideshare.silver.customers")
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
                "customer_id",
                col("city").alias("customer_city"),
                col("rating").alias("customer_rating"),
                "valid_from",
                "valid_to",
                "is_current"
            )
    )
