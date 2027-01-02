from pyspark import pipelines as dp
from pyspark.sql.functions import coalesce, lead, least, lit, col
from pyspark.sql import Window

@dp.materialized_view(
    name="rideshare.gold.dim_vehicles",
    comment="Which vehicle each driver had and when. " \
    "One vehicle per driver at a time",
    cluster_by=["driver_id"],
)
def dim_vehicles():
    drivers_vehicles = Window.partitionBy("driver_id")\
                        .orderBy("__START_AT", "vehicle_id")
    next_vehicle_starts = lead("__START_AT").over(drivers_vehicles)

    return (
        spark.read.table("rideshare.silver.vehicles")
            .filter("driver_id IS NOT NULL")
            .withColumn("valid_from", col("__START_AT"))
            .withColumn(
                "valid_to", 
                coalesce(
                    least(col("__END_AT"), next_vehicle_starts), 
                    lit("9999-12-31").cast("timestamp"),
                    ) 
            )
            .withColumn(
                "is_current", 
                col("valid_to") == lit("9999-12-31").cast("timestamp")
                )
            .select(
                "driver_id",
                "vehicle_id",
                "vehicle_model",
                "vehicle_year",
                "license_plate",
                "valid_from",
                "valid_to",
                "is_current"

            )
    )
