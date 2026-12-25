# TLC Medallion Lakehouse

A local **PySpark + DuckDB** medallion lakehouse built natively on **WSL2 Ubuntu (24.04.4 LTS)** using NYC TLC Yellow Taxi trip data and the Taxi Zone lookup dimension.

Migrated off Windows-specific `winutils.exe` and hardcoded `C:\` paths in favor of dynamic `pathlib` configuration, native Linux I/O, and modular Python packages.

## Architecture

```text
data/
  raw/                        # Monthly TLC Yellow Taxi Parquet inputs (ignored in Git)
  reference/                  # taxi_zone_lookup.csv (broadcast dimension)
lakehouse/                    # Medallion Parquet layers (ignored in Git)
  bronze/yellow_trips         # Raw-typed ingestion + lineage metadata (7,052,769 rows)
  silver/yellow_trips         # Cleaned, deduplicated, enriched trips (6,717,128 rows)
  gold/
    dim_zone                  # Deduplicated zone lookup (265 rows)
    fact_trips_daily_borough  # Daily borough KPIs, ranks & DoD deltas (475 rows)
warehouse/
  bharat_pulse.duckdb         # Analytical SQL warehouse (Gold tables only)
config/                       # Dynamic pathlib settings & Spark/warehouse constants
src/                          # spark_session.py, bronze.py, silver.py, gold.py, warehouse_load.py
notebooks/                    # 01_bronze_and_plans, 02_silver_and_joins, 03_gold_and_warehouse, warehouse_check_up
tests/                        # pytest verification suite
```

> **Warehouse Boundary:** `warehouse/bharat_pulse.duckdb` intentionally stores only curated **Gold** tables (`dim_zone`, `fact_trips_daily_borough`). **Bronze** and **Silver** remain on disk as Parquet files for lineage, reprocessing, and partition pruning.

## Key Engineering Highlights

- **Data Hygiene & Auditability:** `7,052,769` Bronze rows → `6,717,128` Silver rows (`335,641` / **~4.76%** invalid or duplicate records filtered out).
- **Query Plan & Join Tuning:** Explicit `StructType` ingestion schema, broadcast joins (`F.broadcast`) on `taxi_zone_lookup.csv`, predicate pushdown verified via `.explain(mode="formatted")`, and `.coalesce()` before writes to prevent small-file sprawl.
- **Window Analytics:** Daily borough revenue rankings (`dense_rank()`), prior-day comparisons (`lag()`), and day-over-day revenue deltas.
- **Skew Mitigation:** 2-stage salted aggregation on `PULocationID` (`salt` buckets `0..3`) verified against a standard `groupBy` within `< 1e-6` floating-point tolerance (`6.71e-08` max abs diff).
- **Adaptive Execution:** Runs with `spark.sql.adaptive.enabled=true` and `spark.sql.adaptive.coalescePartitions.enabled=true`.

## Environment & Setup (WSL2 Ubuntu)

- **OS:** Ubuntu 24.04.4 LTS (WSL2)
- **Runtime:** Java 21, Python 3.11 (Miniconda env `bharat-pulse-spark`), PySpark, DuckDB, `pytest`

```bash
conda activate bharat-pulse-spark
cd ~/projects/bharat-pulse
pytest -v
```

## Pipeline Commands

Run modules from the project root so `config` resolves cleanly:

```bash
# Build Silver layer (clean, deduplicate, broadcast zone lookups)
python -c "from config import settings; from src import spark_session, silver; spark = spark_session.get_spark_session(); sdf = silver.build_silver_trips(spark); silver.write_silver_trips(sdf); spark.stop()"

# Build Gold layer (dim_zone, fact_trips_daily_borough, salted skew check)
python -c "from src.spark_session import get_spark_session; from src.gold import run_gold_pipeline; spark = get_spark_session(); run_gold_pipeline(spark); spark.stop()"

# Load Gold Parquet into DuckDB warehouse
python -m src.warehouse_load
```

## Notebooks

- `notebooks/01_bronze_and_plans.ipynb` — Bronze ingestion & predicate pushdown plans
- `notebooks/02_silver_and_joins.ipynb` — Silver audit, join plans & bounds checks
- `notebooks/03_gold_and_warehouse.ipynb` — Star schema build, Parquet writes & skew verification
- `notebooks/warehouse_check_up.ipynb` — DuckDB row counts, leaderboards & Parquet parity check

## Repository

`https://github.com/kukshalakshay-blip/tlc-medallion-lakehouse.git`