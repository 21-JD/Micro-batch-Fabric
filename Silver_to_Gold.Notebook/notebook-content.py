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
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql import types as T

SILVER_TABLE = "silver.silver_data"

FACT_TABLE = "gold.fact_trips"
DATE_TABLE = "gold.dim_date"
PAYMENT_TABLE = "gold.dim_payment"
LOCATION_TABLE = "gold.dim_location"

DAILY_TABLE = "gold.agg_daily_revenue"
HOURLY_TABLE = "gold.agg_hourly_trips"

# Create Gold schema
spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

# Read Silver
silver_df = spark.read.table(SILVER_TABLE)

print("Silver table loaded successfully!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

pickup_dates = silver_df.select(
    F.to_date("tpep_pickup_datetime").alias("date")
)

dropoff_dates = silver_df.select(
    F.to_date("tpep_dropoff_datetime").alias("date")
)

all_dates = (
    pickup_dates
    .union(dropoff_dates)
    .filter(F.col("date").isNotNull())
    .distinct()
)

dim_date = all_dates.select(
    F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
    F.col("date"),
    F.year("date").alias("year"),
    F.quarter("date").alias("quarter"),
    F.month("date").alias("month"),
    F.date_format("date", "MMMM").alias("month_name"),
    F.dayofmonth("date").alias("day"),
    F.dayofweek("date").alias("day_of_week"),
    F.date_format("date", "EEEE").alias("day_name"),
    F.weekofyear("date").alias("week_of_year"),
    F.when(
        F.dayofweek("date").isin(1, 7), True
    ).otherwise(False).alias("is_weekend")
)

(
    dim_date.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(DATE_TABLE)
)

print("dim_date created!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

payment_data = [
    (1, "Credit Card"),
    (2, "Cash"),
    (3, "No Charge"),
    (4, "Dispute"),
    (5, "Unknown"),
    (6, "Voided Trip")
]

payment_schema = T.StructType([
    T.StructField("payment_type", T.IntegerType(), False),
    T.StructField("payment_description", T.StringType(), False)
])

dim_payment = spark.createDataFrame(
    payment_data,
    schema=payment_schema
)

(
    dim_payment.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(PAYMENT_TABLE)
)

print("dim_payment created!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

pickup_locations = silver_df.select(
    F.col("PULocationID").alias("location_id")
)

dropoff_locations = silver_df.select(
    F.col("DOLocationID").alias("location_id")
)

all_locations = (
    pickup_locations
    .union(dropoff_locations)
    .filter(F.col("location_id").isNotNull())
    .distinct()
)

dim_location = all_locations.select(
    F.col("location_id").cast("integer")
)

(
    dim_location.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(LOCATION_TABLE)
)

print("dim_location created!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

fact_trips = silver_df.select(
    
    # Date foreign keys
    F.date_format(
        "tpep_pickup_datetime", "yyyyMMdd"
    ).cast("int").alias("pickup_date_key"),

    F.date_format(
        "tpep_dropoff_datetime", "yyyyMMdd"
    ).cast("int").alias("dropoff_date_key"),

    # Dimension foreign keys
    F.col("payment_type").cast("integer"),
    F.col("PULocationID").cast("integer").alias("pickup_location_id"),
    F.col("DOLocationID").cast("integer").alias("dropoff_location_id"),

    # Trip attributes
    F.col("VendorID").cast("integer"),
    F.col("passenger_count").cast("integer"),
    F.col("RatecodeID").cast("integer"),
    F.col("store_and_fwd_flag"),

    # Trip measures
    F.col("trip_distance"),
    F.col("trip_duration_minutes"),

    # Financial measures
    F.col("fare_amount"),
    F.col("extra"),
    F.col("mta_tax"),
    F.col("tip_amount"),
    F.col("tolls_amount"),
    F.col("improvement_surcharge"),
    F.col("total_amount"),
    F.col("congestion_surcharge"),
    F.col("airport_fee")
)

(
    fact_trips.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(FACT_TABLE)
)

print("fact_trips created!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

agg_daily_revenue = (
    silver_df
    .groupBy(
        F.to_date("tpep_pickup_datetime").alias("pickup_date")
    )
    .agg(
        F.count("*").alias("total_trips"),

        F.sum("total_amount").alias("total_revenue"),

        F.avg("fare_amount").alias("avg_fare"),

        F.avg("trip_distance").alias("avg_trip_distance"),

        F.avg("trip_duration_minutes").alias("avg_trip_duration"),

        F.sum("tip_amount").alias("total_tips")
    )
    .withColumn(
        "date_key",
        F.date_format("pickup_date", "yyyyMMdd").cast("int")
    )
)

(
    agg_daily_revenue.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(DAILY_TABLE)
)

print("agg_daily_revenue created!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

agg_hourly_trips = (
    silver_df
    .withColumn(
        "pickup_date",
        F.to_date("tpep_pickup_datetime")
    )
    .withColumn(
        "pickup_hour",
        F.hour("tpep_pickup_datetime")
    )
    .groupBy(
        "pickup_date",
        "pickup_hour"
    )
    .agg(
        F.count("*").alias("total_trips"),

        F.sum("total_amount").alias("total_revenue"),

        F.avg("total_amount").alias("avg_revenue_per_trip"),

        F.avg("trip_duration_minutes").alias("avg_trip_duration")
    )
    .withColumn(
        "date_key",
        F.date_format("pickup_date", "yyyyMMdd").cast("int")
    )
)

(
    agg_hourly_trips.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(HOURLY_TABLE)
)

print("agg_hourly_trips created!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_tables = [
    "gold.dim_date",
    "gold.dim_payment",
    "gold.dim_location",
    "gold.fact_trips",
    "gold.agg_daily_revenue",
    "gold.agg_hourly_trips"
]

for table in gold_tables:
    print(f"\nTable: {table}")

    spark.read.table(table).printSchema()

    spark.read.table(table).show(5, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
