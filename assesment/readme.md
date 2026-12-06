# NYC Taxi Trip Data Pipeline

## Overview

This project processes NYC yellow and green taxi trip data for December 2024 and January 2025 using PySpark on Databricks.

The pipeline combines both taxi datasets, enriches them with pickup and dropoff zone names, and saves the result as a Delta table. It then runs the analytical queries and the data quality checks.

## How to run

**Script:** `assesment.py`

1. Upload these files to the Databricks Volume `/Volumes/development/planning_common_data_dev_base/my_volume`:
   - `green_tripdata_2024-12.parquet`
   - `green_tripdata_2025-01.parquet`
   - `yellow_tripdata_2024-12.parquet`
   - `yellow_tripdata_2025-01.parquet`
   - `taxi_zone_lookup.csv`
2. Open `assesment.py` as a notebook in Databricks and attach it to a cluster.
3. Run all cells. The last line, `run_pipeline()`, runs the full pipeline.
4. Assumptions that Sparksession is already defined in databricks so didnt setup or defined any sparksession

**Configurable paths:** set these at the top of `assesment.py`.

| Setting | Default |
|---|---|
| `CATALOG` | `development` |
| `SCHEMA` | `planning_common_data_dev_base` |
| `VOLUME_PATH` | `/Volumes/{CATALOG}/{SCHEMA}/my_volume` |
| `TARGET_TABLE` | `{CATALOG}.{SCHEMA}.enriched_taxi_trips` |

**Pipeline steps (`run_pipeline`):**

1. `create_volume`: creates the Volume if it doesn't exist.
2. `load_raw_data`: reads the four Parquet files and the zone lookup CSV.
3. `register_temp_views`: registers the raw data as temporary views.
4. `union_taxi_trips`: renames yellow (`tpep_*`) and green (`lpep_*`) columns to a common schema and combines them with `UNION ALL`.
5. `enrich_with_zones`: runs two `LEFT JOIN`s to the zone lookup to add pickup and dropoff borough and zone names.
6. `save_as_delta`: writes the result to `TARGET_TABLE`.
7. Runs the analytics queries: monthly trips and revenue, top 10 pickup zones, and average distance and fare by hour.
8. `quarantine_data`: shows the trips that pass the quarantine rules.
9. `validate_data_quality`: runs the data quality checks on `TARGET_TABLE`.

## Data quality

Bad records can be handled in two ways. The pipeline implements both, and which one to rely on depends on what the data consumer needs.

| Approach | What it does | When to use it |
|---|---|---|
| **Quarantine** | Separates bad records from good ones. Only clean records continue, and the pipeline keeps running. | A small number of bad records is acceptable, and downstream users still need data. |
| **Fail the pipeline** | Counts bad records, logs each failed check with its count, then raises an error to stop the pipeline. | Bad data must never reach downstream users, and someone should investigate first. |

### Step 1: Quarantine (`quarantine_data`)

Each trip gets a flag column, `dq_flg`. It is set to `1` if the trip has any of these problems:

- a negative `fare_amount`
- a NULL `VendorID`
- a `dropoff_datetime` earlier than `pickup_datetime`

Trips with `dq_flg = 1` are quarantined. The function returns only the clean trips (`dq_flg = 0`).

### Step 2: Validate and fail (`validate_data_quality`)

| # | Check | Rule |
|---|---|---|
| 1 | Dropoff before pickup | `dropoff_datetime < pickup_datetime` |
| 2 | Negative fare | `fare_amount < 0` |
| 3 | Missing key values | `pickup_datetime`, `dropoff_datetime` or `fare_amount` is NULL |
| 4 | Duplicate primary key | More than one row with the same `taxi_type`, `VendorID`, `PULocationID`, `DOLocationID` |

**How a failure is handled:**

1. All checks run, so a single run reports every problem, not just the first one.
2. Each failed check adds a message with its count of failed records to an `errors` list.
3. Each message is logged at ERROR level.
4. A `ValueError` is raised to stop the pipeline.

The pipeline doesn't use `try/except` here. Catching the error would hide the failure and let the run continue. Instead, the uncaught `raise` marks the notebook cell or job run as failed.

**Example output when checks fail:**

```
ERROR DQ check failed: 12 trips have negative fares
ERROR DQ check failed: 4 trips have NULL pickup/dropoff time or fare
ValueError: 2 data quality check(s) failed
```

## Logging

- `print` reports row counts for each raw file, the unioned data and the enriched data. It also prints when the temporary views are created and when the Delta table is saved.
- `logger.error` records each failed data quality check.
- `logger.info` records "All data quality checks passed".
- **Detecting a failure:** a failed check raises `ValueError`. The notebook cell (or Databricks job run) then shows as failed, and "Pipeline completed successfully" is not printed.

## Assumptions

- **Revenue** is `SUM(total_amount)`: the full amount charged to the passenger, including fare, extras, taxes, tolls, surcharges and card tips. Cash tips are not recorded in the source data.
- **Trip month** is taken from `pickup_datetime`.
- **Missing values** are kept as NULL, not filled in.
  - `Airport_fee` doesn't exist for green taxis, so it is set to NULL.
  - Trips with an unknown zone ID keep NULL borough and zone values because of the `LEFT JOIN`.

## Idempotency

- The Delta table is written with `mode("overwrite")`, so each run replaces the table instead of appending. Rerunning the pipeline doesn't create duplicate rows.
- `CREATE VOLUME IF NOT EXISTS` and `createOrReplaceTempView` are also safe to run again.

## Results

Screenshots from running `assesment.py` in Databricks.

### 1. Trips and revenue per month

[![Trips and revenue per month](https://github.com/sudeep7978/Take-Two-Interactive_assesment/raw/main/assesment/Result%201.jpeg)](https://github.com/sudeep7978/Take-Two-Interactive_assesment/blob/main/assesment/Result%201.jpeg)

### 2. Top 10 busiest pickup zones

[![Top 10 pickup zones](https://github.com/sudeep7978/Take-Two-Interactive_assesment/raw/main/assesment/Result%202.jpeg)](https://github.com/sudeep7978/Take-Two-Interactive_assesment/blob/main/assesment/Result%202.jpeg)

### 3. Average trip distance and fare by hour

[![Average distance and fare by hour](https://github.com/sudeep7978/Take-Two-Interactive_assesment/raw/main/assesment/Result%203.jpeg)](https://github.com/sudeep7978/Take-Two-Interactive_assesment/blob/main/assesment/Result%203.jpeg)

### 4. Data quality check output

[![Data quality check output](https://github.com/sudeep7978/Take-Two-Interactive_assesment/raw/main/assesment/Result%204.jpeg)](https://github.com/sudeep7978/Take-Two-Interactive_assesment/blob/main/assesment/Result%204.jpeg)

## Data dictionary

See [DATA_DICTIONARY.md](DATA_DICTIONARY.md).


