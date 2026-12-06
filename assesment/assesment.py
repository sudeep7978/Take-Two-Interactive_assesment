import logging
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)
CATALOG = "development"
SCHEMA = "planning_common_data_dev_base"
VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/my_volume"
TARGET_TABLE = f"{CATALOG}.{SCHEMA}.enriched_taxi_trips"

PRIMARY_KEY = ["taxi_type", "VendorID", "PULocationID", "DOLocationID"]
NOT_NULL_COLUMNS = PRIMARY_KEY + ["fare_amount", "total_amount"]


# Step 1: Create Volume

def create_volume() -> None:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.my_volume")
    logger.info("Volume ensured.")

# Step 2: Load raw data
def load_raw_data() -> dict:
    """Read the four parquet files and the zone lookup CSV. Returns a dict of DataFrames."""
    green_2024_12 = spark.read.parquet(f"{VOLUME_PATH}/green_tripdata_2024-12.parquet")
    green_2025_01 = spark.read.parquet(f"{VOLUME_PATH}/green_tripdata_2025-01.parquet")
    yellow_2024_12 = spark.read.parquet(f"{VOLUME_PATH}/yellow_tripdata_2024-12.parquet")
    yellow_2025_01 = spark.read.parquet(f"{VOLUME_PATH}/yellow_tripdata_2025-01.parquet")
    zone_lookup = spark.read.csv(f"{VOLUME_PATH}/taxi_zone_lookup.csv", header=True)

    print(f"green_tripdata_2024_12: {green_2024_12.count()} rows")
    print(f"green_tripdata_2025_01: {green_2025_01.count()} rows")
    print(f"yellow_tripdata_2024_12: {yellow_2024_12.count()} rows")
    print(f"yellow_tripdata_2025_01: {yellow_2025_01.count()} rows")

    return {
        "green_2024_12": green_2024_12,
        "green_2025_01": green_2025_01,
        "yellow_2024_12": yellow_2024_12,
        "yellow_2025_01": yellow_2025_01,
        "zone_lookup": zone_lookup,
    }


# ---------------------------------------------------------------------------
# Step 3: Register temp views
# ---------------------------------------------------------------------------
def register_temp_views(raw: dict) -> None:
    """Create temporary views for all raw DataFrames."""
    raw["green_2024_12"].createOrReplaceTempView("green_tripdata_2024_12_v_s1")
    raw["green_2025_01"].createOrReplaceTempView("green_tripdata_2025_01_v_s2")
    raw["yellow_2024_12"].createOrReplaceTempView("yellow_tripdata_2024_12_v_s1")
    raw["yellow_2025_01"].createOrReplaceTempView("yellow_tripdata_2025_01_v_s2")
    raw["zone_lookup"].createOrReplaceTempView("zone_look_up_v")
    print("Temporary views created.")


# ---------------------------------------------------------------------------
# Step 4: Union all taxi trips
# ---------------------------------------------------------------------------
def union_taxi_trips() -> DataFrame:
    """Union yellow and green taxi data into a single DataFrame."""
    unioned_df = spark.sql("""
    SELECT
      VendorID,
      tpep_pickup_datetime AS pickup_datetime,
      tpep_dropoff_datetime AS dropoff_datetime,
      passenger_count, trip_distance, RatecodeID, store_and_fwd_flag,
      PULocationID, DOLocationID, payment_type, fare_amount, extra,
      mta_tax, tip_amount, tolls_amount, improvement_surcharge,
      total_amount, congestion_surcharge, Airport_fee,
      'yellow' AS taxi_type
    FROM yellow_tripdata_2024_12_v_s1
    UNION ALL
    SELECT
      VendorID,
      tpep_pickup_datetime AS pickup_datetime,
      tpep_dropoff_datetime AS dropoff_datetime,
      passenger_count, trip_distance, RatecodeID, store_and_fwd_flag,
      PULocationID, DOLocationID, payment_type, fare_amount, extra,
      mta_tax, tip_amount, tolls_amount, improvement_surcharge,
      total_amount, congestion_surcharge, Airport_fee,
      'yellow' AS taxi_type
    FROM yellow_tripdata_2025_01_v_s2
    UNION ALL
    SELECT
      VendorID,
      lpep_pickup_datetime AS pickup_datetime,
      lpep_dropoff_datetime AS dropoff_datetime,
      passenger_count, trip_distance, RatecodeID, store_and_fwd_flag,
      PULocationID, DOLocationID, payment_type, fare_amount, extra,
      mta_tax, tip_amount, tolls_amount, improvement_surcharge,
      total_amount, congestion_surcharge,
      CAST(NULL AS DOUBLE) AS Airport_fee,
      'green' AS taxi_type
    FROM green_tripdata_2024_12_v_s1
    UNION ALL
    SELECT
      VendorID,
      lpep_pickup_datetime AS pickup_datetime,
      lpep_dropoff_datetime AS dropoff_datetime,
      passenger_count, trip_distance, RatecodeID, store_and_fwd_flag,
      PULocationID, DOLocationID, payment_type, fare_amount, extra,
      mta_tax, tip_amount, tolls_amount, improvement_surcharge,
      total_amount, congestion_surcharge,
      CAST(NULL AS DOUBLE) AS Airport_fee,
      'green' AS taxi_type
    FROM green_tripdata_2025_01_v_s2
    """)
    unioned_df.createOrReplaceTempView("unioned_taxi_trips")
    print(f"Unioned trips: {unioned_df.count()} rows")
    return unioned_df

# Step 5: Enrich with zone lookup

def enrich_with_zones() -> DataFrame:
    """Join unioned trips with the zone lookup to add borough/zone names."""
    enriched_df = spark.sql("""
    SELECT
        t.*,
        pu.Borough   AS pickup_borough,
        pu.Zone      AS pickup_zone,
        do_loc.Borough AS dropoff_borough,
        do_loc.Zone    AS dropoff_zone
    FROM unioned_taxi_trips t
    LEFT JOIN zone_look_up_v pu      ON t.PULocationID  = pu.LocationID
    LEFT JOIN zone_look_up_v do_loc  ON t.DOLocationID = do_loc.LocationID
    """)
    enriched_df.createOrReplaceTempView("enriched_taxi_trips")
    print(f"Enriched trips: {enriched_df.count()} rows")
    return enriched_df

# Step 6: Save as Delta table

def save_as_delta() -> None:
    """Persist the enriched taxi trips as a Delta table."""
    enriched_df = spark.table("enriched_taxi_trips")
    enriched_df.write.format("delta").mode("overwrite").saveAsTable(TARGET_TABLE)
    print(f"Delta table saved: {TARGET_TABLE}")

# Step 7: Analytics queries

def revenue_per_month() -> DataFrame:
    """Total trips and revenue per month, split by taxi type."""
    return spark.sql("""
    SELECT
        DATE_TRUNC('MONTH', pickup_datetime) AS trip_month,
        taxi_type,
        COUNT(*)            AS total_trips,
        SUM(total_amount)   AS total_revenue
    FROM enriched_taxi_trips
    GROUP BY DATE_TRUNC('MONTH', pickup_datetime), taxi_type
    ORDER BY trip_month, taxi_type
    """)


def top_pickup_zones() -> DataFrame:
    """Top 10 busiest pickup zones by trip count."""
    return spark.sql("""
    SELECT
        pickup_zone, pickup_borough,
        COUNT(*) AS total_trips
    FROM enriched_taxi_trips
    GROUP BY pickup_zone, pickup_borough
    ORDER BY total_trips DESC
    LIMIT 10
    """)


def avg_distance_fare_by_hour() -> DataFrame:
    """Average trip distance and fare by hour of day."""
    return spark.sql("""
    SELECT
        HOUR(pickup_datetime) AS pickup_hour,
        ROUND(AVG(trip_distance), 2) AS avg_trip_distance,
        ROUND(AVG(fare_amount), 2)   AS avg_fare
    FROM enriched_taxi_trips
    GROUP BY HOUR(pickup_datetime)
    ORDER BY pickup_hour
    """)

# Step 8: Data quality validation

def validate_data_quality(df: DataFrame) -> None:
    """Run data-quality checks and raise if any fail."""
    errors = []

    invalid_timestamp_count = df.where(F.col("dropoff_datetime") < F.col("pickup_datetime")).count()
    if invalid_timestamp_count > 0:
        errors.append(f"{invalid_timestamp_count} trips have dropoff before pickup")

    negative_fare_count = df.where(F.col("fare_amount") < 0).count()
    if negative_fare_count > 0:
        errors.append(f"{negative_fare_count} trips have negative fares")

    null_count = df.where(
        F.col("pickup_datetime").isNull()
        | F.col("dropoff_datetime").isNull()
        | F.col("fare_amount").isNull()
    ).count()
    if null_count > 0:
        errors.append(f"{null_count} trips have NULL pickup/dropoff time or fare")

    duplicate_key_count = df.groupBy(PRIMARY_KEY).count().where(F.col("count") > 1).count()
    if duplicate_key_count > 0:
        errors.append(f"{duplicate_key_count} primary keys appear more than once")

    if errors:
        for error in errors:
            logger.error("DQ check failed: %s", error)
        raise ValueError(f"{len(errors)} data quality check(s) failed")

    logger.info("All data quality checks passed")
    print("All data quality checks passed ")
# 9.  Quarantine the data that fails the data quality check
from pyspark.sql import functions as F
def quarantine_data():
    df=spark.table("development.planning_common_data_dev_base.enriched_taxi_trips")
    df_temp=df.withColumn("dq_flg",F.when((F.col("fare_amount").cast("int")<0)  | (F.col("VendorID").isNull()) | (F.col("VendorID").isNull()) |
    (F.col("dropoff_datetime") < F.col("pickup_datetime")),1).otherwise(0))
    df_final=df_temp.filter(F.col("dq_flg") !=1)
    display(df_final)
    return df_final


# Pipeline orchestrator
def run_pipeline() -> None:

    # 1. Ensure volume exists
    create_volume()

    # 2. Load raw data
    raw = load_raw_data()

    # 3. Register temp views
    register_temp_views(raw)

    # 4. Union taxi trips
    union_taxi_trips()

    # 5. Enrich with zone lookup
    enrich_with_zones()

    # 6. Save as Delta
    save_as_delta()

    # 7. Analytics as per assingment
    print(" Revenue per Month")
    display(revenue_per_month())

    print("Top 10 Pickup Zones")
    display(top_pickup_zones())

    print("Avg Distance & Fare by Hour")
    display(avg_distance_fare_by_hour())

    # 8.Quarantine the data that fails the data quality check retuning the corrected data
    df=quarantine_data()
    # 9. Data quality validation
    df = spark.table(TARGET_TABLE)
    validate_data_quality(df)
    print("Pipeline completed successfully")



run_pipeline()
