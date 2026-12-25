from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.window import Window

from config import settings


def build_dim_zone(spark: SparkSession) -> DataFrame:
    """Read and deduplicate taxi zone reference CSV."""
    return (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(str(settings.TAXI_ZONE_CSV))
        .dropDuplicates(["LocationID"])
    )


def build_fact_trips_daily_borough(spark: SparkSession, dim_zone: DataFrame) -> DataFrame:
    """Build daily borough KPI fact table with Broadcast Join and Window analytics."""
    silver_df = spark.read.parquet(str(settings.SILVER_DIR / "yellow_trips"))

    enriched_df = (
        silver_df
        .withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
        .join(
            F.broadcast(
                dim_zone.select(
                    F.col("LocationID").alias("PULocationID"),
                    F.col("Borough").alias("pickup_borough"),
                )
            ),
            on="PULocationID",
            how="left",
        )
        .withColumn("pickup_borough", F.coalesce(F.col("pickup_borough"), F.lit("Unknown")))
    )

    daily_df = (
        enriched_df
        .groupBy("pickup_date", "pickup_borough")
        .agg(
            F.count("*").alias("trip_count"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("trip_distance"), 2).alias("avg_distance"),
        )
    )

    rank_win = Window.partitionBy("pickup_date").orderBy(F.col("total_revenue").desc())
    trend_win = Window.partitionBy("pickup_borough").orderBy("pickup_date")

    return (
        daily_df
        .withColumn("daily_borough_rank", F.dense_rank().over(rank_win))
        .withColumn("prev_day_revenue", F.lag("total_revenue", 1).over(trend_win))
        .withColumn("dod_revenue_change", F.round(F.col("total_revenue") - F.col("prev_day_revenue"), 2))
    )


def verify_salted_zone_aggregation(spark: SparkSession, num_buckets: int = 4) -> dict:
    """Compare 2-stage salted aggregation on PULocationID vs standard groupBy."""
    silver_df = spark.read.parquet(str(settings.SILVER_DIR / "yellow_trips"))

    std_df = (
        silver_df
        .groupBy("PULocationID")
        .agg(F.sum("total_amount").alias("std_total"))
    )

    salted_df = (
        silver_df
        .withColumn("salt", (F.rand(seed=42) * num_buckets).cast("int"))
        .groupBy("PULocationID", "salt")
        .agg(F.sum("total_amount").alias("partial_total"))
        .groupBy("PULocationID")
        .agg(F.sum("partial_total").alias("salted_total"))
    )

    diff_df = (
        std_df.join(salted_df, on="PULocationID", how="outer")
        .withColumn("abs_diff", F.abs(F.col("std_total") - F.col("salted_total")))
    )
    max_diff = diff_df.agg(F.max("abs_diff").alias("max_diff")).collect()[0]["max_diff"]
    return {"max_abs_diff": float(max_diff), "passed": max_diff < 1e-6}


def run_gold_pipeline(spark: SparkSession) -> None:
    """Execute Gold layer build and write Parquet outputs."""
    dim_zone = build_dim_zone(spark)
    fact_daily = build_fact_trips_daily_borough(spark, dim_zone)

    dim_zone.coalesce(1).write.mode("overwrite").parquet(str(settings.GOLD_DIR / "dim_zone"))
    fact_daily.coalesce(1).write.mode("overwrite").parquet(str(settings.GOLD_DIR / "fact_trips_daily_borough"))

    skew_check = verify_salted_zone_aggregation(spark)
    print(f"Gold dim_zone count: {dim_zone.count()}")
    print(f"Gold fact_trips_daily_borough count: {fact_daily.count()}")
    print(f"Skew salted verification: {skew_check}")