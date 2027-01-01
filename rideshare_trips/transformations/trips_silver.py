from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *

BRONZE = "rideshare.bronze.trips"
SILVER = "rideshare.silver.trips"

@dp.temporary_view(name="trips_clean")
@dp.expect_all_or_drop(
    {
    "valid_trip_id": "trip_id IS NOT NULL",
    "valid_updated_datetime": "updated_datetime IS NOT NULL",
    }
)
@dp.expect_all({
    "has_customer_id": "customer_id IS NOT NULL",
    "has_driver_id": "driver_id IS NOT NULL",
    "has_pickup_datetime": "pickup_datetime IS NOT NULL",
    "has_pickup_location": "pickup_location IS NOT NULL",
    "valid_customer_id": "customer_id IS NULL OR customer_id > 0",
    "valid_driver_id": "driver_id IS NULL OR driver_id > 0",
    "pickup_not_in_future": """
            pickup_datetime IS NULL OR pickup_datetime <= updated_datetime
    """,
    "completed_has_dropoff": """
            trip_status IS NULL or lower(trip_status) <> 'completed' or (dropoff_location IS NOT NULL AND dropoff_datetime IS NOT NULL)
    """,
    "dropoff_after_pickup": """
            dropoff_datetime IS NULL OR dropoff_datetime >= pickup_datetime
    """,
    "distance_not_negative": "distance_km IS NULL OR distance_km >= 0",
    "fare_not_negative": "fare_amount IS NULL OR fare_amount >= 0",

    }
)
def trips_clean():

    return (
        spark.readStream.table(BRONZE)
        .withColumns({
            "pickup_location": expr("nullif(trim(pickup_location), '')"),
            "dropoff_location": expr("nullif(trim(dropoff_location),'')"),
            "trip_status": expr("initcap(trim(trip_status))"),
            "processed_at": current_timestamp(),
        })
    )

dp.create_streaming_table(
    name=SILVER,
    comment="Cleaned trips, latest version of each",
    cluster_by=["trip_id"],

)
dp.create_auto_cdc_flow(
    target=SILVER,
    source="trips_clean",
    keys=["trip_id"],
    sequence_by="updated_datetime",
    except_column_list=["_rescued_data"],
    stored_as_scd_type=1,
)