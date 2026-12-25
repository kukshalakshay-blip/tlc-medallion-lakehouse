import os
from pyspark.sql import SparkSession
from config import settings


def configure_windows_hadoop() -> None:
    """Ensure HADOOP_HOME and C:\\hadoop\\bin are set before Spark JVM starts."""
    if os.name == "nt":
        os.environ.setdefault("HADOOP_HOME", settings.HADOOP_HOME)
        current_path = os.environ.get("PATH", "")
        if settings.HADOOP_BIN.lower() not in current_path.lower():
            os.environ["PATH"] = f"{settings.HADOOP_BIN};{current_path}"


def get_spark_session(app_name: str = settings.SPARK_APP_NAME) -> SparkSession:
    """Create or retrieve a SparkSession configured for local lakehouse work."""
    configure_windows_hadoop()

    spark = (
    SparkSession.builder
    .appName(app_name)
    .master(settings.SPARK_MASTER)
    .config("spark.driver.memory", "6g")
    .config("spark.sql.shuffle.partitions", settings.SPARK_SHUFFLE_PARTITIONS)
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
    .getOrCreate()
)
    return spark