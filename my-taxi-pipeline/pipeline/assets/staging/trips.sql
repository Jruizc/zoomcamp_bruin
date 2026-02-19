/* @bruin

name: staging.trips
type: duckdb.sql

materialization:
  type: table
  strategy: create+replace

depends:
  - ingestion.trips
  - ingestion.payment_lookup

custom_checks:
  - name: row_count_positive
    description: Staging trips should have at least one row
    value: 1
    query: |
      SELECT COUNT(*) > 0
      FROM staging.trips

@bruin */

SELECT
    t.tpep_pickup_datetime as pickup_datetime,
    t.tpep_dropoff_datetime as dropoff_datetime,
    t.pu_location_id as pickup_location_id,
    t.do_location_id as dropoff_location_id,
    t.fare_amount,
    t.taxi_type,
    p.payment_type_name
FROM ingestion.trips t
LEFT JOIN ingestion.payment_lookup p
    ON t.payment_type = p.payment_type_id
WHERE pickup_datetime >= '{{ start_datetime }}'
  AND pickup_datetime < '{{ end_datetime }}'
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY pickup_datetime, dropoff_datetime,
                 pickup_location_id, dropoff_location_id, t.fare_amount
    ORDER BY pickup_datetime
) = 1
