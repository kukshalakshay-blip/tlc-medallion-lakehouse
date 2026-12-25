from pathlib import Path
import os

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
DATA_RAW_DIR = DATA_DIR / "raw"
DATA_REF_DIR = DATA_DIR / "reference"
TAXI_ZONE_CSV = DATA_REF_DIR / "taxi_zone_lookup.csv"

LAKEHOUSE_DIR = BASE_DIR / "lakehouse"
BRONZE_DIR = LAKEHOUSE_DIR / "bronze"
SILVER_DIR = LAKEHOUSE_DIR / "silver"
GOLD_DIR = LAKEHOUSE_DIR / "gold"
WAREHOUSE_DIR = BASE_DIR / "warehouse"

# Spark defaults (tuned for local WSL2 dev + AQE visibility)
SPARK_APP_NAME = "BharatPulseLakehouse"
SPARK_MASTER = "local[*]"
SPARK_SHUFFLE_PARTITIONS = "8"

# Windows-only fallback (guarded in src/spark_session.py by `if os.name == "nt":`)
HADOOP_HOME = os.getenv("HADOOP_HOME", r"C:\hadoop")
HADOOP_BIN = os.getenv("HADOOP_BIN", r"C:\hadoop\bin")
