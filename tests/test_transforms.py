from pathlib import Path
from config import settings


def test_lakehouse_and_warehouse_artifacts_exist():
    assert settings.BASE_DIR == Path("/home/akshay/projects/bharat-pulse")
    assert settings.TAXI_ZONE_CSV.exists()
    assert (settings.BRONZE_DIR / "yellow_trips").exists()
    assert (settings.SILVER_DIR / "yellow_trips").exists()
    assert (settings.GOLD_DIR / "dim_zone").exists()
    assert (settings.GOLD_DIR / "fact_trips_daily_borough").exists()
    assert (settings.WAREHOUSE_DIR / "bharat_pulse.duckdb").exists()
