from uber_lite.common.config import (
    GOLD_DAILY_METRICS_PATH,
    GOLD_HOURLY_HOTSPOTS_PATH,
)
from uber_lite.common.spark_session import get_spark_session

spark = get_spark_session("InspectGold")
spark.sparkContext.setLogLevel("WARN")

print("\n--- GOLD: Daily Business Metrics ---")
spark.read.format("delta").load(GOLD_DAILY_METRICS_PATH).show(10, truncate=False)

print("\n--- GOLD: Hourly Demand Hotspots ---")
spark.read.format("delta").load(GOLD_HOURLY_HOTSPOTS_PATH).show(10, truncate=False)
