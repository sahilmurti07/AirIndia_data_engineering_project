from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql import functions
from pyspark import pipelines as dp

# --------------------------------------

exp_rule = {
    "valid_booking_id":   "booking_id IS NOT NULL",
    "valid_passenger_id": "passenger_id IS NOT NULL",
    "valid_flight_id":    "flight_id IS NOT NULL",
    "valid_airport_id":   "airport_id IS NOT NULL",
    "valid_amount":       "amount >= 0",
    "valid_booking_date": "booking_date IS NOT NULL"
}

@dp.table(
    name = "staging_bookings"
)
def staging_bookings():
    df = spark.readStream.format('delta').load("/Volumes/airindia_flight_catalog/bronze/bronze_volume/bookings/data/")
    return df

# -----------------------------------------

@dp.table(
    name = "trans_bookings"
)
def trans_bookings():
    df = spark.readStream.table("staging_bookings")
    df = df.withColumn("booking_date",col("booking_date").cast("timestamp"))\
        .withColumn("modifiedDate",current_timestamp())\
        .withColumn("amount",col("amount").cast("double"))\
        .drop("_rescued_data")
    return df

# ----------------------------------------------

@dp.table(
    name = "silver_bookings"
)
@dp.expect_all_or_drop(exp_rule)
def silver_bookings():
    df = spark.readStream.table("trans_bookings")
    return df

# ----------------------------------------------



# airports

@dp.temporary_view()
def staging_airports():
    df = spark.readStream.format('delta').load("/Volumes/airindia_flight_catalog/bronze/bronze_volume/airports/data/")
    df = df.withColumn("modifiedDate",current_timestamp()).drop("_rescued_data")
    return df

# ----------------------------------------------

dp.create_streaming_table("silver_airports")
dp.expect_all_or_drop(exp_rule)
dp.create_auto_cdc_flow(
    target = "silver_airports",
    source = "staging_airports",
    keys = ["airport_id"],
    sequence_by = col("modifiedDate"),
    stored_as_scd_type = 1
)

# -------------------------------------------------

# passengers

@dp.temporary_view()
def staging_passengers():
    df = spark.readStream.format('delta').load("/Volumes/airindia_flight_catalog/bronze/bronze_volume/passengers/data/")
    df = df.withColumn("modifiedDate",current_timestamp()).drop("_rescued_data")
    return df


dp.create_streaming_table("silver_passengers")
dp.expect_all_or_drop(exp_rule)

dp.create_auto_cdc_flow(
    target = "silver_passengers",
    source = "staging_passengers",
    keys = ["passenger_id"],
    sequence_by = col("modifiedDate"),
    stored_as_scd_type = 1
)

# -------------------------------------------------------
# airports

@dp.temporary_view()
def staging_flights():
    df = spark.readStream.format('delta').load("/Volumes/airindia_flight_catalog/bronze/bronze_volume/flights/data/")
    df = df.withColumn("flight_date",col("flight_date").cast("timestamp"))\
        .withColumn("modifiedDate",current_timestamp())\
        .drop("_rescued_data")
    return df

# ----------------------------------------------

dp.create_streaming_table("silver_flights")
dp.expect_all_or_drop(exp_rule)
dp.create_auto_cdc_flow(
    target = "silver_flights",
    source = "staging_flights",
    keys = ["flight_id"],
    sequence_by = col("modifiedDate"),
    stored_as_scd_type = 1
)



# gold business view

dp.create_streaming_table("silver_obt")

@dp.append_flow(
  target = "silver_obt",
  name = "obt_bookings",
)

def silver_bookings():
    df = spark.readStream.table("silver_bookings")
    return df


@dp.append_flow(
  target = "silver_obt",
  name = "obt_passengers",
)

def silver_passengers():
    df = spark.readStream.table("silver_passengers")
    return df



@dp.append_flow(
  target = "silver_obt",
  name = "obt_flights",
)

def silver_flights():
    df = spark.readStream.table("silver_flights")
    return df    


@dp.append_flow(
  target = "silver_obt",
  name = "obt_airports",
)

def silver_airports():
    df = spark.readStream.table("silver_airports")
    return df






