"""@bruin
name: ingestion.trips
type: python
image: python:3.11
connection: duckdb-default

materialization:
  type: table
  strategy: append

columns:
  - name: VendorID
    type: integer
    description: A code indicating the TPEP provider
    primary_key: true
  - name: tpep_pickup_datetime
    type: timestamp
    description: Date and time when the meter was engaged
    primary_key: true
  - name: tpep_dropoff_datetime
    type: timestamp
    description: Date and time when the meter was disengaged
  - name: passenger_count
    type: integer
    description: Number of passengers in the vehicle
  - name: trip_distance
    type: double
    description: Distance traveled in miles
  - name: RatecodeID
    type: integer
    description: Fare rate code
  - name: store_and_fwd_flag
    type: varchar
    description: Flag indicating if trip data was stored in vehicle memory
  - name: PULocationID
    type: integer
    description: TLC Zone where the pickup occurred
    primary_key: true
  - name: DOLocationID
    type: integer
    description: TLC Zone where the dropoff occurred
  - name: payment_type
    type: integer
    description: Payment type code
  - name: fare_amount
    type: double
    description: The time and distance fare
  - name: extra
    type: double
    description: Miscellaneous extras and surcharges
  - name: mta_tax
    type: double
    description: MTA tax
  - name: tip_amount
    type: double
    description: Tip amount
  - name: tolls_amount
    type: double
    description: Total tolls paid
  - name: total_amount
    type: double
    description: Total amount charged to passenger
  - name: taxi_type
    type: varchar
    description: Type of taxi (yellow or green)
    primary_key: true
  - name: extracted_at
    type: timestamp
    description: Timestamp when data was extracted
@bruin"""

import json
import os
from datetime import datetime
import pandas as pd
import pyarrow.parquet as pq
import requests
from io import BytesIO


def materialize():
    """
    Fetch NYC taxi trip data from TLC public API.

    Uses Bruin runtime context:
    - BRUIN_START_DATE / BRUIN_END_DATE for date window
    - BRUIN_VARS for taxi_types (yellow, green)

    Returns data in raw format; deduplication handled in staging layer.
    """
    # Read pipeline variables
    bruin_vars_json = os.getenv("BRUIN_VARS", "{}")
    bruin_vars = json.loads(bruin_vars_json)
    taxi_types = bruin_vars.get("taxi_types", ["yellow", "green"])

    # Read date window
    start_date = os.getenv("BRUIN_START_DATE", "2022-01-01")
    end_date = os.getenv("BRUIN_END_DATE", "2022-01-31")

    # Extraction timestamp for lineage
    extraction_time = datetime.utcnow()

    # Collect data for each taxi type
    dfs = []
    for taxi_type in taxi_types:
        df = _fetch_taxi_data_monthly(
            taxi_type, start_date, end_date, extraction_time
        )
        if df is not None and len(df) > 0:
            dfs.append(df)

    # Combine all data
    if dfs:
        final_df = pd.concat(dfs, ignore_index=True)
    else:
        # Return empty DataFrame with correct schema
        final_df = _create_empty_dataframe()

    return final_df


def _fetch_taxi_data_monthly(taxi_type, start_date, end_date, extraction_time):
    """
    Fetch taxi data for a specific type across the date range.

    Data source: https://d37ci6vzurychx.cloudfront.net/trip-data/
    Files: <taxi_type>_tripdata_<year>-<month>.parquet
    """
    try:
        start_dt = pd.to_datetime(start_date)
        end_dt = pd.to_datetime(end_date)

        dfs = []

        # Generate date range (monthly files)
        current = start_dt
        while current <= end_dt:
            year = current.year
            month = current.month

            # Construct file URL
            filename = f"{taxi_type}_tripdata_{year:04d}-{month:02d}.parquet"
            url = f"https://d37ci6vzurychx.cloudfront.net/trip-data/{filename}"

            print(f"Fetching {taxi_type} data for {year}-{month:02d}...")

            try:
                # Fetch parquet file
                response = requests.get(url, timeout=30)
                response.raise_for_status()

                # Read parquet from bytes
                parquet_file = pq.read_table(BytesIO(response.content))
                df = parquet_file.to_pandas()

                # Add taxi type and extraction timestamp
                df["taxi_type"] = taxi_type
                df["extracted_at"] = extraction_time

                # Filter to requested date range
                if "tpep_pickup_datetime" in df.columns:
                    df = df[
                        (df["tpep_pickup_datetime"] >= start_dt)
                        & (df["tpep_pickup_datetime"] <= end_dt)
                    ]

                if len(df) > 0:
                    dfs.append(df)
                    print(f"  ✓ Loaded {len(df)} rows")
                else:
                    print(f"  ✓ No rows in date range")

            except requests.exceptions.HTTPError as e:
                if response.status_code == 404:
                    print(f"  ✗ File not found (may not exist yet)")
                else:
                    print(f"  ✗ HTTP Error: {e}")
            except Exception as e:
                print(f"  ✗ Error: {e}")

            # Move to next month
            if current.month == 12:
                current = pd.to_datetime(f"{year + 1}-01-01")
            else:
                current = pd.to_datetime(f"{year}-{month + 1:02d}-01")

        if dfs:
            return pd.concat(dfs, ignore_index=True)
        else:
            return None

    except Exception as e:
        print(f"Error fetching {taxi_type} taxi data: {e}")
        return None


def _create_empty_dataframe():
    """Create empty DataFrame with correct schema."""
    return pd.DataFrame({
        "VendorID": pd.Series(dtype="int64"),
        "tpep_pickup_datetime": pd.Series(dtype="datetime64[ns]"),
        "tpep_dropoff_datetime": pd.Series(dtype="datetime64[ns]"),
        "passenger_count": pd.Series(dtype="int64"),
        "trip_distance": pd.Series(dtype="float64"),
        "RatecodeID": pd.Series(dtype="int64"),
        "store_and_fwd_flag": pd.Series(dtype="object"),
        "PULocationID": pd.Series(dtype="int64"),
        "DOLocationID": pd.Series(dtype="int64"),
        "payment_type": pd.Series(dtype="int64"),
        "fare_amount": pd.Series(dtype="float64"),
        "extra": pd.Series(dtype="float64"),
        "mta_tax": pd.Series(dtype="float64"),
        "tip_amount": pd.Series(dtype="float64"),
        "tolls_amount": pd.Series(dtype="float64"),
        "total_amount": pd.Series(dtype="float64"),
        "taxi_type": pd.Series(dtype="object"),
        "extracted_at": pd.Series(dtype="datetime64[ns]"),
    })


