import duckdb
from config import settings


def load_gold_to_duckdb(db_path: str | None = None) -> None:
    """Register Gold Parquet views/tables inside a local DuckDB warehouse."""
    target_db = db_path or str(settings.WAREHOUSE_DIR / "bharat_pulse.duckdb")
    settings.WAREHOUSE_DIR.mkdir(parents=True, exist_ok=True)

    dim_zone_path = str(settings.GOLD_DIR / "dim_zone" / "*.parquet")
    fact_daily_path = str(settings.GOLD_DIR / "fact_trips_daily_borough" / "*.parquet")

    con = duckdb.connect(target_db)
    try:
        con.execute(f"""
            CREATE OR REPLACE TABLE dim_zone AS
            SELECT * FROM read_parquet('{dim_zone_path}');
        """)
        con.execute(f"""
            CREATE OR REPLACE TABLE fact_trips_daily_borough AS
            SELECT * FROM read_parquet('{fact_daily_path}');
        """)

        print("DuckDB tables loaded:", [r[0] for r in con.execute("SHOW TABLES").fetchall()])
        top_days = con.execute("""
            SELECT pickup_date, pickup_borough, trip_count, total_revenue, daily_borough_rank, dod_revenue_change
            FROM fact_trips_daily_borough
            WHERE daily_borough_rank = 1
            ORDER BY total_revenue DESC
            LIMIT 5
        """).fetchall()

        for row in top_days:
            print(row)

    finally:
        con.close()

if __name__== "__main__":
    load_gold_to_duckdb()    