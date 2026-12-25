import pyspark.sql.functions as F
from config import settings


def load_taxi_zones(spark):
    """Load the small Taxi Zone lookup table for broadcast enrichment."""
    return (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(str(settings.TAXI_ZONE_CSV))
        .select(
            F.col("LocationID").cast("int").alias("location_id"),
            F.trim(F.col("Borough")).alias("borough"),
            F.trim(F.col("Zone")).alias("zone"),
            F.trim(F.col("service_zone")).alias("service_zone"),
        )
        .dropDuplicates(["location_id"])
    )


def build_silver_trips(spark):
    """Clean, deduplicate, enrich with broadcast zone lookups, and write Silver trips."""
    bronze_df = spark.read.parquet(str(settings.BRONZE_DIR / "yellow_trips"))
    zones_df = load_taxi_zones(spark)

    pu_zones = zones_df.select(
        F.col("location_id").alias("PULocationID"),
        F.col("borough").alias("pu_borough"),
        F.col("zone").alias("pu_zone"),
    )
    do_zones = zones_df.select(
        F.col("location_id").alias("DOLocationID"),
        F.col("borough").alias("do_borough"),
        F.col("zone").alias("do_zone"),
    )

    duration_minutes = (
        F.unix_timestamp(F.col("tpep_dropoff_datetime").cast("timestamp"))
        - F.unix_timestamp(F.col("tpep_pickup_datetime").cast("timestamp"))
    ) / 60.0

    silver_df = (
        bronze_df
        # Keep only plausible trip records (quarantine/exclude bad fares, distances, or negative durations)
        .filter(
            F.col("tpep_pickup_datetime").isNotNull()
            & F.col("tpep_dropoff_datetime").isNotNull()
            & (F.col("fare_amount") >= 0)
            & (F.col("total_amount") > 0)
            & (F.col("trip_distance") >= 0)
        )
        .withColumn("trip_duration_min", F.round(duration_minutes, 2))
        .filter((F.col("trip_duration_min") > 0) & (F.col("trip_duration_min") <= 1440))
        .withColumn("pickup_date", F.to_date(F.col("tpep_pickup_datetime")))
        .withColumn("store_and_fwd_flag", F.coalesce(F.trim(F.col("store_and_fwd_flag")), F.lit("N")))
        .withColumn("passenger_count", F.coalesce(F.col("passenger_count"), F.lit(1).cast("long")))
        # Exact/near-duplicate guard using null-safe business keys
        .dropDuplicates([
            "VendorID",
            "tpep_pickup_datetime",
            "tpep_dropoff_datetime",
            "PULocationID",
            "DOLocationID",
            "total_amount",
        ])
        # Broadcast joins for small lookup tables
        .join(F.broadcast(pu_zones), on="PULocationID", how="left")
        .join(F.broadcast(do_zones), on="DOLocationID", how="left")
        .withColumn("pu_borough", F.coalesce(F.col("pu_borough"), F.lit("Unknown")))
        .withColumn("do_borough", F.coalesce(F.col("do_borough"), F.lit("Unknown")))
    )
    return silver_df


def write_silver_trips(silver_df) -> None:
    """Write Silver trips partitioned by pickup_date for fast downstream pruning."""
    (
        silver_df
        .write
        .mode("overwrite")
        .partitionBy("pickup_date")
        .parquet(str(settings.SILVER_DIR / "yellow_trips"))
    )