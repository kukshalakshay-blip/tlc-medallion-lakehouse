from pathlib import Path
import duckdb
from config import settings


def test_lakehouse_and_warehouse_artifacts_exist():
    expected_root = Path(__file__).resolve().parents[1]
    assert settings.BASE_DIR == expected_root
    assert settings.TAXI_ZONE_CSV.exists()
    assert (settings.BRONZE_DIR / "yellow_trips").exists()
    assert (settings.SILVER_DIR / "yellow_trips").exists()
    assert (settings.GOLD_DIR / "dim_zone").exists()
    assert (settings.GOLD_DIR / "fact_trips_daily_borough").exists()

    db_files = list(settings.WAREHOUSE_DIR.glob("*.duckdb"))
    assert db_files, f"No DuckDB file found in {settings.WAREHOUSE_DIR}"


def test_duckdb_gold_tables_and_parquet_parity():
    db_files = sorted(settings.WAREHOUSE_DIR.glob("*.duckdb"))
    assert db_files, f"No DuckDB file found in {settings.WAREHOUSE_DIR}"

    con = duckdb.connect(str(db_files[0]), read_only=True)
    try:
        tables = {r[0] for r in con.execute("SHOW TABLES").fetchall()}
        assert {"dim_zone", "fact_trips_daily_borough"}.issubset(tables)

        dim_count = con.execute("SELECT COUNT(*) FROM dim_zone").fetchone()[0]
        fact_count = con.execute("SELECT COUNT(*) FROM fact_trips_daily_borough").fetchone()[0]
        assert dim_count > 0
        assert fact_count > 0

        cols = {
            r[0]
            for r in con.execute("DESCRIBE fact_trips_daily_borough").fetchall()
        }
        assert {"pickup_date", "pickup_borough", "total_revenue", "prev_day_revenue"}.issubset(cols)

        bad_rows = con.execute(
            """
            SELECT COUNT(*)
            FROM fact_trips_daily_borough
            WHERE pickup_date IS NULL
               OR pickup_borough IS NULL
               OR total_revenue < 0
            """
        ).fetchone()[0]
        assert bad_rows == 0

        gold_fact_glob = str(settings.GOLD_DIR / "fact_trips_daily_borough" / "*.parquet")
        parquet_count = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{gold_fact_glob}')"
        ).fetchone()[0]
        assert fact_count == parquet_count
    finally:
        con.close()
