from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    avg,
    col,
    count,
    round,
    sum,
    to_date,
    when,
)


def aggregate_daily_business_metrics(silver_df: DataFrame) -> DataFrame:
    daily_df = (
        silver_df.withColumn("trip_date", to_date(col("trip_start_timestamp")))
        .groupBy("trip_date", "company")
        .agg(
            count("trip_id").alias("total_trips"),
            round(sum("trip_total"), 2).alias("total_revenue"),
            round(sum("fare"), 2).alias("total_fare"),
            round(sum("tips"), 2).alias("total_tips"),
            round(
                when(sum("fare") > 0, (sum("tips") / sum("fare")) * 100).otherwise(0.0),
                2,
            ).alias("avg_tip_percentage"),
            round(avg("trip_miles"), 2).alias("avg_trip_miles"),
            round(avg("trip_seconds"), 0).cast("int").alias("avg_trip_seconds"),
            round(avg("speed_mph"), 2).alias("avg_speed_mph"),
        )
    )
    return daily_df


def aggregate_hourly_demand_hotspots(silver_df: DataFrame) -> DataFrame:
    hotspots_df = (
        silver_df.filter(col("pickup_community_area").isNotNull())
        .filter(col("dropoff_community_area").isNotNull())
        .groupBy(
            "pickup_community_area",
            "dropoff_community_area",
            "hour_of_day",
            "is_weekend",
        )
        .agg(
            count("trip_id").alias("trip_volume"),
            round(avg("fare"), 2).alias("avg_fare"),
            round(avg("trip_miles"), 2).alias("avg_miles"),
            round(avg(col("trip_seconds") / 60.0), 2).alias("avg_duration_minutes"),
        )
    )
    return hotspots_df
