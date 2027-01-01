from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *

@dp.temporary_view(name="payments_clean")
@dp.expect_all_or_drop(
    {
    "valid_payment_id": "payment_id IS NOT NULL",
    "valid_updated_datetime": "updated_datetime IS NOT NULL",
    }
)
@dp.expect_all(
    {
    "has_trip": "trip_id IS NOT NULL",
    "valid_trip_id": "trip_id IS NULL or trip_id > 0",
    "has_amount": "payment_amount IS NOT NULL",
    "valid_amount": "payment_amount IS NULL or payment_amount >= 0",
    "has_payment_method": "payment_method IS NOT NULL",
    "has_payment_status": "payment_status IS NOT NULL",
    }
)
def clean_payments():

    return (
        spark.readStream.table("rideshare.bronze.payments")
            .withColumns(
                {
                    "payment_method": expr("nullif(trim(payment_method), '')"),
                    "payment_status": expr("nullif(initcap(trim(payment_status)), '')"),
                    "processed_at": current_timestamp(),
                }
            )
    )

dp.create_streaming_table(
    name="rideshare.silver.payments",
    comment="Payments table for trips",
    cluster_by=["payment_id"]
)
dp.create_auto_cdc_flow(
    target="rideshare.silver.payments",
    source="payments_clean",
    keys=["payment_id"],
    sequence_by="updated_datetime",
    except_column_list=["_rescued_data"],
    stored_as_scd_type=1,
)
