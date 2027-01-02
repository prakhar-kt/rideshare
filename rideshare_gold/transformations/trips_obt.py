from pyspark import pipelines as dp
from pyspark.sql.functions import *

PAID_STATUSES = ["Success"]

def read_trips():
    """Trips with calculated columns"""
    return (
        spark.read.table(
            "rideshare.silver.trips"
        )
        .select("trip_id",
                "customer_id",
                "driver_id",
                "trip_status",
                "pickup_datetime",
                "dropoff_datetime",
                "pickup_location",
                "dropoff_location",
                "distance_km",
                "fare_amount",
                "created_datetime",
                "updated_datetime"
                )
        .withColumns(
            {
                "pickup_date": expr("to_date(pickup_datetime)"),
                "trip_duration_minutes": expr("timestampdiff(MINUTE, " \
                                                "pickup_datetime, dropoff_datetime)"),
                "fare_per_km": expr("cast(try_divide(fare_amount, distance_km) AS DECIMAL(10,2))"),
                "trip_start_time": expr("coalesce(pickup_datetime, created_datetime)")
            }
        )
    )

def read_payments():
    """One row per trip"""
    is_paid = lower(col("payment_status")) == "success"
    return (
        spark.read.table("rideshare.silver.payments")
            .filter("trip_id IS NOT NULL")
            .groupBy("trip_id")
            .agg(
                max_by("payment_method", "updated_datetime").alias("payment_method"),
                max_by("payment_status", "updated_datetime").alias("payment_status"),
                sum_(when(is_paid, col("payment_amount"))).alias("amount_paid"),
                count("*").alias("payment_attempts"),
            )
    )

def valid_at_trip_time(dimension):

    return (
        (col("t.trip_start_time") >= col(f"{dimension}.valid_from"))
        & (col("t.trip_start_time") < col(f"{dimension}.valid_to"))
    )


@dp.materialized_view(
    name="rideshare.gold.trips_obt",
    comment="One row per trip per customer, driver, vehicle and payment details",
    cluster_by=["pickup_date"],
)
@dp.expect_all(
    {
        "has_customer": "has_customer_details",
        "has_driver": "has_driver_details",
        "has_vehicle": "has_vehicle_details",
    }
)
def trips_obt():
    trips = read_trips().alias("t")
    payments = read_payments().alias("p")
    customers = spark.read.table("rideshare.gold.dim_customers").alias("c")
    drivers = spark.read.table("rideshare.gold.dim_drivers").alias("d")
    vehicles = spark.read.table("rideshare.gold.dim_vehicles").alias("v")

    return (
        trips
        .join(customers, (col("t.customer_id") == col("c.customer_id")) & valid_at_trip_time("c"), "left")
        .join(drivers, (col("t.driver_id") == col("d.driver_id")) & valid_at_trip_time("d"), "left")
        .join(vehicles, (col("t.driver_id") == col("v.driver_id")) & valid_at_trip_time("v"), "left")
        .join(payments, (col("t.trip_id") == col("t.trip_id")), "left")
        .select(
            "t.*",
            "c.customer_city", "c.customer_rating",
            "d.driver_city", "d.driver_rating",
            "v.vehicle_id", "v.vehicle_model", "v.vehicle_year",
            "p.payment_method", "p.payment_status", "p.amount_paid", 
            "p.payment_attempts",
            col("c.customer_id").isNotNull().alias("has_customer_details"),
            col("d.driver_id").isNotNull().alias("has_driver_details"),
            col("v.driver_id").isNotNull().alias("has_vehicle_details")
        )
        .drop("trip_time")
    )