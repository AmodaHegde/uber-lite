from delta.tables import DeltaTable

from uber_lite.common.config import (
    GOLD_DAILY_METRICS_PATH,
    GOLD_HOURLY_HOTSPOTS_PATH,
    POWERBI_EXPORT_PATH,
    SILVER_PATH,
)
from uber_lite.common.spark_session import get_spark_session
from uber_lite.transformations.gold_transforms import (
    aggregate_daily_business_metrics,
)


def export_daily_metrics(spark):
    current_gold = spark.read.format("delta").load(GOLD_DAILY_METRICS_PATH)

    (
        current_gold.write.mode("overwrite")
        .option("compression", "snappy")
        .parquet(POWERBI_EXPORT_PATH)
    )


def upsert_daily_metrics(spark, metrics_df):
    if not DeltaTable.isDeltaTable(spark, GOLD_DAILY_METRICS_PATH):
        print(f"[INFO] Initializing Gold Table at: {GOLD_DAILY_METRICS_PATH}")
        (
            metrics_df.write.format("delta")
            .mode("overwrite")
            .partitionBy("trip_date")
            .save(GOLD_DAILY_METRICS_PATH)
        )
    else:
        gold_table = DeltaTable.forPath(spark, GOLD_DAILY_METRICS_PATH)
        (
            gold_table.alias("target")
            .merge(
                metrics_df.alias("source"),
                "target.trip_date = source.trip_date AND target.company = source.company",
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    export_daily_metrics(spark)


def upsert_hourly_hotspots(spark, hotspots_df):
    if not DeltaTable.isDeltaTable(spark, GOLD_HOURLY_HOTSPOTS_PATH):
        print(f"[INFO] Initializing Gold Table at: {GOLD_HOURLY_HOTSPOTS_PATH}")
        (
            hotspots_df.write.format("delta")
            .mode("overwrite")
            .partitionBy("is_weekend", "hour_of_day")
            .save(GOLD_HOURLY_HOTSPOTS_PATH)
        )
    else:
        gold_table = DeltaTable.forPath(spark, GOLD_HOURLY_HOTSPOTS_PATH)
        match_cond = """
            target.pickup_community_area = source.pickup_community_area AND
            target.dropoff_community_area = source.dropoff_community_area AND
            target.hour_of_day = source.hour_of_day AND
            target.is_weekend = source.is_weekend
        """
        (
            gold_table.alias("target")
            .merge(hotspots_df.alias("source"), match_cond)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )


def run_gold_job():
    spark = get_spark_session("UberLite-Gold-Analytics")
    spark.sparkContext.setLogLevel("WARN")

    print(f"[INFO] Reading clean Silver data from: {SILVER_PATH}")
    silver_df = spark.read.format("delta").load(SILVER_PATH)

    print("[INFO] Computing daily business metrics...")
    daily_metrics_df = aggregate_daily_business_metrics(silver_df)
    upsert_daily_metrics(spark, daily_metrics_df)

    # print("[INFO] Computing hourly demand hotspots...")
    # hourly_hotspots_df = aggregate_hourly_demand_hotspots(silver_df)
    # upsert_hourly_hotspots(spark, hourly_hotspots_df)

    print("[INFO] Gold marts updated successfully.")


if __name__ == "__main__":
    run_gold_job()
