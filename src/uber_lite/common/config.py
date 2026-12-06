from pathlib import Path

BASE_DIR = Path(__file__).resolve().parents[3]

# Data Lake Storage Paths
BRONZE_PATH = str(BASE_DIR / "data_lake" / "bronze" / "taxi_trips")
SILVER_PATH = str(BASE_DIR / "data_lake" / "silver" / "taxi_trips")
GOLD_DAILY_METRICS_PATH = str(BASE_DIR / "data_lake" / "gold" / "dailymetrics")
GOLD_HOURLY_HOTSPOTS_PATH = str(BASE_DIR / "data_lake" / "gold" / "hourlyhotspots")

# Streaming Checkpoint Paths
BRONZE_CHECKPOINT = str(BASE_DIR / "checkpoints" / "bronze" / "taxi_trips")
SILVER_CHECKPOINT = str(BASE_DIR / "checkpoints" / "silver" / "taxi_trips")

# Powerbi export path
POWERBI_EXPORT_PATH = "/mnt/d/powerbi/reports/export"
