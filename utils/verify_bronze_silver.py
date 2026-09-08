"""
from pyspark.sql.functions import col

from uber_lite.common.config import BRONZE_PATH, SILVER_PATH
from uber_lite.common.spark_session import get_spark_session

spark = get_spark_session("VerifyBronzeSilver")
spark.sparkContext.setLogLevel("WARN")

# 1. Read Bronze and Silver tables as batch DataFrames
bronze_df = spark.read.format("delta").load(BRONZE_PATH)
silver_df = spark.read.format("delta").load(SILVER_PATH)

bronze_count = bronze_df.count()
silver_count = silver_df.count()

print("==========================================")
print(f"Bronze Total Rows : {bronze_count}")
print(f"Silver Total Rows : {silver_count}")
print(f"Difference        : {bronze_count - silver_count}")
print("==========================================")

# 2. Check why records might differ (Data Quality filter drops)
corrupt_records_df = bronze_df.filter(
    col("trip_id").isNull()
    | col("trip_start_timestamp").isNull()
    | (col("trip_seconds").cast("int") < 0)
    | (col("trip_miles").cast("double") < 0.0)
    | (col("fare").cast("double") < 0.0)
)
corrupt_count = corrupt_records_df.count()
print(f"Records failing Data Quality filters in Bronze: {corrupt_count}")

# 3. Check for duplicates in Bronze
unique_bronze_ids = bronze_df.select("trip_id").distinct().count()
print(f"Unique trip_ids in Bronze: {unique_bronze_ids}")

# 4. Preview sample rows in Silver
print("\n--- Sample Records in Silver ---")
silver_df.select(
    "trip_id",
    "trip_start_timestamp",
    "fare",
    "speed_mph",
    "trip_year",
    "trip_month",
).show(5, truncate=False)

==========================================
Bronze Total Rows : 821140
Silver Total Rows : 110698
Difference        : 710442
==========================================
Records failing Data Quality filters in Bronze: 275117
26/09/08 13:46:18 WARN GarbageCollectionMetrics: To enable non-built-in garbage collector(s) List(G1 Concurrent GC), users should configure it(them) to spark.eventLog.gcMetrics.youngGenerationGarbageCollectors or spark.eventLog.gcMetrics.oldGenerationGarbageCollectors
Unique trip_ids in Bronze: 203443

--- Sample Records in Silver ---
+----------------------------------------+--------------------+-----+---------+---------+----------+
|trip_id                                 |trip_start_timestamp|fare |speed_mph|trip_year|trip_month|
+----------------------------------------+--------------------+-----+---------+---------+----------+
|eb9f47767ef278ec28002f643f6915b9a2ec5e0c|2026-07-31 23:30:00 |3.25 |0.0      |2026     |7         |
|e3887c5c928641845cddc4dfc1e8bf647fb36b45|2026-07-31 23:00:00 |14.21|16.63    |2026     |7         |
|84ff62a3227c2144b7728eada02ec0d443c1b625|2026-07-31 22:00:00 |3.25 |0.0      |2026     |7         |
|f80f19dfe95540cb35700c1d6bd3f0e9add24464|2026-07-31 21:45:00 |13.84|22.31    |2026     |7         |
|20125da1826ab0ce58e9641666c86247e0e501ce|2026-07-31 20:00:00 |13.17|16.93    |2026     |7         |
+----------------------------------------+--------------------+-----+---------+---------+----------+
only showing top 5 rows

"""

from deltalake import DeltaTable

# Load the Delta table from a local path or cloud bucket (S3, ADLS, GCS)
dt = DeltaTable("./data_lake/silver/taxi_trips")

# Convert directly to a Pandas DataFrame
df = dt.to_pandas()
print(df.columns)

# Alternatively, convert to a PyArrow Table for faster, zero-copy performance
# arrow_table = dt.to_pyarrow_dataset()
