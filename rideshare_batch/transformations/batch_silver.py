from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *

BRONZE = "rideshare.bronze"
SILVER = "rideshare.silver"

def required(key):
    return {
        f"valid_{key}": f"{key} IS NOT NULL",
        "valid_updated_time": "updated_datetime IS NOT NULL"
    }

FITS_SCHEMA = {
    "all_values_fit_schema": "_rescued_data IS NULL"
}



@dp.temporary_view(name="customers_clean")
@dp.expect_all_or_drop(required("customer_id"))
@dp.expect_all({
    "has_email": "email IS NOT NULL",
    "valid_email": "email is NULL OR email LIKE '%_@%_.%_'",
    "has_rating": "rating is NOT NULL",
    "valid_rating": "rating is NULL or rating BETWEEN 1 AND 5",
    "has_phone": "phone is NOT NULL",
    "valid_phone": """
        phone IS NULL OR (
            phone RLIKE '^[0-9+(). x-]+$'
            AND length(regexp_replace(split_part(phone, 'x', 1), '[^0-9]', '')) BETWEEN 10 AND 15
        )
    """,
    **FITS_SCHEMA
})
def customers_clean():
    return (
        spark.readStream.table(f"{BRONZE}.customers")
            .withColumns(
                {
                    "customer_name": expr("nullif(trim(customer_name), '')"),
                    "email": expr("lower(trim(email))"),
                    "phone": expr("nullif(trim(phone), '')"),
                    "city": expr("nullif(trim(city), '')"),
                    "processed_at": current_timestamp(),

                }
            )
    )

@dp.temporary_view(name="drivers_clean")
@dp.expect_all_or_drop(required("driver_id"))
@dp.expect_all({
    "has_name": "driver_name IS NOT NULL AND driver_name != ''",
    "has_license": "license_number IS NOT NULL AND license_number != ''",
    "valid_license": "license_number IS NULL OR license_number RLIKE '^[A-Z]{2}[0-9]{6}$'",
    "has_rating": "driver_rating IS NOT NULL",
    "valid_rating": "driver_rating IS NULL OR driver_rating BETWEEN 1 AND 5",
    })
def drivers_clean():
    return (
        spark.readStream.table(f"{BRONZE}.drivers")
        .withColumns(
            {
                "driver_name": expr("nullif(trim(driver_name), '')"),
                "license_number": expr("nullif(upper(trim(license_number)), '')"),
                "city": expr("nullif(trim(city), '')"),
                "processed_at": current_timestamp(),

            }
        )
    )

@dp.temporary_view(name="vehicles_clean")
@dp.expect_all_or_drop(required("vehicle_id"))
@dp.expect_all({
    "has_driver_id": "driver_id IS NOT NULL AND driver_id != ''",
    "has_vehicle_model": "vehicle_model IS NOT NULL AND vehicle_model != ''",
    "has_vehicle_year": "vehicle_year IS NOT NULL AND vehicle_year != ''",
    "has_license_plate": "license_plate IS NOT NULL AND license_plate != ''",
    "valid_driver_id": "driver_id IS NULL or driver_id > 0",
    "valid_vehicle_year": "vehicle_year IS NULL or vehicle_year > 0",
    "valid_license_plate": "license_plate IS NULL OR license_plate RLIKE '^[A-Z]{2}[0-9]{4}$'",

})
def clean_vehicles():
    return (
        spark.readStream.table(f"{BRONZE}.vehicles")
            .withColumns({
                "vehicle_model": expr("nullif(trim(vehicle_model), '')"),
                "vehicle_year": expr("nullif(trim(vehicle_year), '')"),
                "license_plate": expr("nullif(upper(trim(license_plate)), '')"),
                "processed_at": current_timestamp(),
            })
    )

NOT_TRACKED = [
                "updated_datetime", 
                "ingested_at",
                "source_file",
                "processed_at",
               ]

def create_silver_table(name, key, scd_type, also_not_tracked=()):

    target = f"{SILVER}.{name}"
    history = {}
    if scd_type == 2:
        history["track_history_except_column_list"] = NOT_TRACKED + list(also_not_tracked)
    
    dp.create_streaming_table(
        name=target,
        comment=f"Cleaned {name}, SCD type {scd_type}",
        cluster_by=[key],
    )

    dp.create_auto_cdc_flow(
        target=target,
        source=f"{name}_clean",
        keys=[key],
        sequence_by="updated_datetime",
        except_column_list=["_rescued_data"],
        stored_as_scd_type=scd_type,
        **history
    )



create_silver_table("customers", "customer_id", scd_type=2, also_not_tracked=["rating", "email", "phone"])

create_silver_table("drivers", "driver_id", scd_type=2, also_not_tracked=["driver_rating"])

create_silver_table("vehicles", "vehicle_id", scd_type=2, also_not_tracked=["vehicle_model", "vehicle_year",])


