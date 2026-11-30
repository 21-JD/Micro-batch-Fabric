# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "641e33d3-d169-40fe-921b-9385bd07786a",
# META       "default_lakehouse_name": "NY_data",
# META       "default_lakehouse_workspace_id": "2f2fee21-f1d9-463c-b330-eec0705177db",
# META       "known_lakehouses": [
# META         {
# META           "id": "641e33d3-d169-40fe-921b-9385bd07786a"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "known_warehouses": []
# META     }
# META   }
# META }

# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.types import *
from delta.tables import DeltaTable

BRONZE_TABLE = "NY_data.bronze.bronze_raw"
SILVER_TABLE = "NY_data.silver.silver_data"
CHECKPOINT_TABLE = "control.pipeline_checkpoint"

# Get the last processed timestamp from the checkpoint
checkpoint = (
    spark.read.table(CHECKPOINT_TABLE)
    .filter(F.col("pipeline_name") == "bronze_to_silver")
    .select("last_processed_time")
    .first()
)

last_processed_time = (
    checkpoint["last_processed_time"]
    if checkpoint is not None
    else None
)

print(f"Last processed time: {last_processed_time}")

print("Bronze to Silver transformation started")

# Read Bronze table
bronze_df = spark.read.table(BRONZE_TABLE)

# Get records based on ingestion_time
if last_processed_time is None:
    print("First run: Processing all existing Bronze records.")
    new_records = bronze_df

else:
    print(f"Processing records after {last_processed_time}")

    new_records = bronze_df.filter(
        F.col("ingestion_time") > F.lit(last_processed_time)
    )

print("Bronze schema:")
new_records.printSchema()

display(new_records.limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = new_records

# Integer columns
integer_columns = [
    "VendorID",
    "passenger_count",
    "RatecodeID",
    "PULocationID",
    "DOLocationID",
    "payment_type"
]

for col_name in integer_columns:
    if col_name in df.columns:
        df = df.withColumn(
            col_name,
            F.col(col_name).cast("integer")
        )

# Decimal columns
decimal_columns = [
    "trip_distance",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "airport_fee"
]

for col_name in decimal_columns:
    if col_name in df.columns:
        df = df.withColumn(
            col_name,
            F.col(col_name).cast("double")
        )

df = df.withColumn(

    "tpep_pickup_datetime",
    F.to_timestamp(
        "tpep_pickup_datetime",
        "MM/dd/yyyy hh:mm:ss a"
    )
)
# Convert dropoff timestamp
df = df.withColumn(
    "tpep_dropoff_datetime",
    F.to_timestamp(
        "tpep_dropoff_datetime",
        "MM/dd/yyyy hh:mm:ss a"
    )
)

df.printSchema()
df.show(5)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

rules = (
    F.col("passenger_count").isNotNull() &
    (F.col("trip_distance") > 0) &
    (F.col("trip_distance") < 100) &
    (F.col("total_amount") > 0) &
    (F.col("fare_amount") >= 0) &
    F.col("tpep_pickup_datetime").isNotNull() &
    F.col("tpep_dropoff_datetime").isNotNull() &
    (F.year("tpep_pickup_datetime") == 2023) &
    (F.col("tpep_dropoff_datetime") > F.col("tpep_pickup_datetime"))
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.select(
    F.count("*").alias("total_records"),

    F.count_if(F.col("passenger_count").isNotNull()).alias("passenger_valid"),

    F.count_if(
        (F.col("trip_distance") > 0) &
        (F.col("trip_distance") < 100)
    ).alias("distance_valid"),

    F.count_if(F.col("total_amount") > 0).alias("total_amount_valid"),

    F.count_if(F.col("fare_amount") >= 0).alias("fare_valid"),

    F.count_if(F.col("tpep_pickup_datetime").isNotNull()).alias("pickup_valid"),

    F.count_if(F.col("tpep_dropoff_datetime").isNotNull()).alias("dropoff_valid"),

    F.count_if(
        F.year("tpep_pickup_datetime") == 2023
    ).alias("year_valid"),

    F.count_if(
        F.col("tpep_dropoff_datetime") >
        F.col("tpep_pickup_datetime")
    ).alias("dropoff_valid_order")
).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

transformed = (
    df
    .filter(rules)
    # Calculate derived columns
    .withColumns({
        "trip_duration_minutes": (
            F.unix_timestamp("tpep_dropoff_datetime") -
            F.unix_timestamp("tpep_pickup_datetime")
        ) / 60,

        "pickup_month": F.date_format(
            "tpep_pickup_datetime", "yyyy-MM"
        )
    })
)
transformed.show(5)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
    CREATE SCHEMA IF NOT EXISTS silver
""")
print("Silver schema is ready!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(
    transformed.write
    .format("delta")
    .mode("append")
    .saveAsTable(SILVER_TABLE)
)

print("Silver table created successfully!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver = spark.read.format("delta").table(SILVER_TABLE)
silver.show(5)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

max_processed_time = (
    new_records
    .agg(F.max("ingestion_time").alias("max_time"))
    .first()["max_time"]
)
checkpoint_update = spark.createDataFrame(
    [("bronze_to_silver", max_processed_time)],
    ["pipeline_name", "last_processed_time"]
).withColumn(
    "updated_at", F.current_timestamp()
)
checkpoint_table = DeltaTable.forName(
    spark, CHECKPOINT_TABLE
)

(
    checkpoint_table.alias("target")
    .merge(
        checkpoint_update.alias("source"),
        "target.pipeline_name = source.pipeline_name"
    )
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

print(f"Checkpoint updated to: {max_processed_time}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

processed_count = transformed.count()

if processed_count > 0:
    notebookutils.notebook.exit("DATA_PROCESSED")
else:
    notebookutils.notebook.exit("NO_NEW_DATA")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# from pyspark.sql.types import (
#     StructType, StructField, StringType, TimestampType
# )
# from pyspark.sql import functions as F

# spark.sql("CREATE SCHEMA IF NOT EXISTS control")

# CHECKPOINT_TABLE = "control.pipeline_checkpoint"

# checkpoint_schema = StructType([
#     StructField("pipeline_name", StringType(), False),
#     StructField("last_processed_time", TimestampType(), True)
# ])

# checkpoint_df = spark.createDataFrame(
#     [("bronze_to_silver", None)],
#     schema=checkpoint_schema
# ).withColumn(
#     "updated_at", F.current_timestamp()
# )

# if not spark.catalog.tableExists(CHECKPOINT_TABLE):
#     (
#         checkpoint_df.write
#         .format("delta")
#         .mode("errorifexists")
#         .saveAsTable(CHECKPOINT_TABLE)
#     )

# print("Checkpoint table initialized!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
