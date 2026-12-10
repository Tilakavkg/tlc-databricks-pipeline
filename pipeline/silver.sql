-- Silver layer (Lakeflow Spark Declarative Pipeline source file)
--
-- Reads the two Bronze tables and builds:
--   workspace.tlc_silver.silver_trips       clean trips, one row per trip, with quality flags
--   workspace.tlc_silver.silver_quarantine  rows rejected, with the reason
--
-- Rules (from the profiling notebook):
--   QUARANTINE : unreadable stream messages, dropoff not after pickup, trip_time <= 0
--   FLAG (keep): pickup before request, zero miles, zero fare, negative driver pay,
--                trip_time disagrees with timestamps, outliers
--   DEDUPLICATE: one row per trip across batch AND stream (natural key below);
--                the batch copy wins, otherwise the earliest stream arrival

-- ---------------------------------------------------------------------------
-- 1. Stream: parse the raw JSON text into typed columns
-- ---------------------------------------------------------------------------
CREATE TEMPORARY VIEW stream_parsed AS
SELECT
  value_json,
  `partition` AS kafka_partition,
  `offset`    AS kafka_offset,
  _ingested_at,
  from_json(
    value_json,
    'hvfhs_license_num STRING, dispatching_base_num STRING, originating_base_num STRING,
     request_datetime STRING, on_scene_datetime STRING, pickup_datetime STRING, dropoff_datetime STRING,
     PULocationID INT, DOLocationID INT, trip_miles DOUBLE, trip_time BIGINT,
     base_passenger_fare DOUBLE, tolls DOUBLE, bcf DOUBLE, sales_tax DOUBLE,
     congestion_surcharge DOUBLE, airport_fee DOUBLE, tips DOUBLE, driver_pay DOUBLE,
     shared_request_flag STRING, shared_match_flag STRING, access_a_ride_flag STRING,
     wav_request_flag STRING, wav_match_flag STRING, cbd_congestion_fee DOUBLE,
     event_id STRING, event_ts STRING, produced_ts STRING'
  ) AS j
FROM workspace.tlc_bronze.trips_stream;

-- Messages that parsed into a usable trip
CREATE TEMPORARY VIEW stream_valid AS
SELECT
  j.hvfhs_license_num, j.dispatching_base_num, j.originating_base_num,
  try_cast(j.request_datetime  AS TIMESTAMP_NTZ) AS request_datetime,
  try_cast(j.on_scene_datetime AS TIMESTAMP_NTZ) AS on_scene_datetime,
  try_cast(j.pickup_datetime   AS TIMESTAMP_NTZ) AS pickup_datetime,
  try_cast(j.dropoff_datetime  AS TIMESTAMP_NTZ) AS dropoff_datetime,
  j.PULocationID, j.DOLocationID, j.trip_miles, j.trip_time,
  j.base_passenger_fare, j.tolls, j.bcf, j.sales_tax, j.congestion_surcharge,
  j.airport_fee, j.tips, j.driver_pay,
  j.shared_request_flag, j.shared_match_flag, j.access_a_ride_flag,
  j.wav_request_flag, j.wav_match_flag, j.cbd_congestion_fee,
  'stream' AS source,
  j.event_id,
  _ingested_at AS ingested_at
FROM stream_parsed
WHERE j.event_id IS NOT NULL
  AND j.trip_time IS NOT NULL
  AND try_cast(j.pickup_datetime  AS TIMESTAMP_NTZ) IS NOT NULL
  AND try_cast(j.dropoff_datetime AS TIMESTAMP_NTZ) IS NOT NULL;

-- Messages that did not (truncated JSON, test messages, missing fields)
CREATE TEMPORARY VIEW stream_unreadable AS
SELECT
  'unreadable_stream_message' AS reject_reason,
  'stream'                    AS source,
  j.event_id                  AS event_id,
  CAST(NULL AS STRING)        AS hvfhs_license_num,
  CAST(NULL AS TIMESTAMP_NTZ) AS pickup_datetime,
  CAST(NULL AS TIMESTAMP_NTZ) AS dropoff_datetime,
  CAST(NULL AS BIGINT)        AS trip_time,
  value_json                  AS raw_json,
  kafka_partition,
  kafka_offset,
  _ingested_at                AS ingested_at
FROM stream_parsed
WHERE j.event_id IS NULL
   OR j.trip_time IS NULL
   OR try_cast(j.pickup_datetime  AS TIMESTAMP_NTZ) IS NULL
   OR try_cast(j.dropoff_datetime AS TIMESTAMP_NTZ) IS NULL;

-- ---------------------------------------------------------------------------
-- 2. Batch + stream into one shape, then deduplicate across both sources
-- ---------------------------------------------------------------------------
CREATE TEMPORARY VIEW trips_unified AS
SELECT
  hvfhs_license_num, dispatching_base_num, originating_base_num,
  request_datetime, on_scene_datetime, pickup_datetime, dropoff_datetime,
  PULocationID, DOLocationID, trip_miles, trip_time,
  base_passenger_fare, tolls, bcf, sales_tax, congestion_surcharge,
  airport_fee, tips, driver_pay,
  shared_request_flag, shared_match_flag, access_a_ride_flag,
  wav_request_flag, wav_match_flag, cbd_congestion_fee,
  'batch' AS source,
  CAST(NULL AS STRING) AS event_id,
  _ingested_at AS ingested_at
FROM workspace.tlc_bronze.trips_batch
UNION ALL
SELECT * FROM stream_valid;

CREATE TEMPORARY VIEW trips_dedup AS
SELECT *
FROM (
  SELECT
    *,
    row_number() OVER (
      PARTITION BY hvfhs_license_num, pickup_datetime, dropoff_datetime,
                   PULocationID, DOLocationID, driver_pay
      ORDER BY CASE WHEN source = 'batch' THEN 0 ELSE 1 END, ingested_at
    ) AS rn
  FROM trips_unified
) ranked
WHERE rn = 1;

-- ---------------------------------------------------------------------------
-- 3. Silver trips: clean rows + quality flags
-- ---------------------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW workspace.tlc_silver.silver_trips (
  -- rows that fail these are dropped here and appear in silver_quarantine
  -- (expectations are checked against the OUTPUT columns, so trip_seconds, not trip_time)
  CONSTRAINT dropoff_after_pickup EXPECT (dropoff_datetime > pickup_datetime) ON VIOLATION DROP ROW,
  CONSTRAINT positive_trip_time   EXPECT (trip_seconds > 0) ON VIOLATION DROP ROW,
  -- warn only: counts show up in the pipeline UI, rows are kept and flagged
  CONSTRAINT fare_positive        EXPECT (base_passenger_fare > 0),
  CONSTRAINT miles_positive       EXPECT (trip_miles > 0)
)
COMMENT 'Clean HVFHV trips (batch + stream), one row per trip, with data quality flags'
TBLPROPERTIES ('delta.feature.timestampNtz' = 'supported')
AS
SELECT
  sha2(concat_ws('|',
    hvfhs_license_num,
    CAST(pickup_datetime  AS STRING),
    CAST(dropoff_datetime AS STRING),
    CAST(PULocationID AS STRING),
    CAST(DOLocationID AS STRING),
    CAST(driver_pay   AS STRING)), 256)                       AS trip_id,
  hvfhs_license_num,
  dispatching_base_num,
  originating_base_num,
  request_datetime,
  on_scene_datetime,
  pickup_datetime,
  dropoff_datetime,
  CAST(pickup_datetime AS DATE)                               AS pickup_date,
  PULocationID,
  DOLocationID,
  trip_miles,
  trip_time                                                   AS trip_seconds,
  base_passenger_fare,
  tolls,
  bcf,
  sales_tax,
  congestion_surcharge,
  airport_fee,
  cbd_congestion_fee,
  tips,
  driver_pay,
  (shared_request_flag = 'Y')                                 AS shared_request,
  (shared_match_flag   = 'Y')                                 AS shared_match,
  (access_a_ride_flag  = 'Y')                                 AS access_a_ride,
  (wav_request_flag    = 'Y')                                 AS wav_request,
  (wav_match_flag      = 'Y')                                 AS wav_match,
  CASE WHEN pickup_datetime >= request_datetime
       THEN timestampdiff(SECOND, request_datetime, pickup_datetime) END AS wait_seconds,
  (pickup_datetime < request_datetime)                        AS request_after_pickup,
  (trip_miles <= 0)                                           AS is_zero_miles,
  (base_passenger_fare <= 0)                                  AS is_zero_fare,
  (driver_pay < 0)                                            AS is_negative_driver_pay,
  (abs(trip_time - timestampdiff(SECOND, pickup_datetime, dropoff_datetime)) > 60)
                                                              AS trip_time_mismatch,
  (trip_miles > 200 OR trip_time > 21600 OR base_passenger_fare > 500)
                                                              AS is_outlier,
  source,
  event_id,
  ingested_at
FROM trips_dedup;

-- ---------------------------------------------------------------------------
-- 4. Quarantine: everything rejected, with the reason
-- ---------------------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW workspace.tlc_silver.silver_quarantine
COMMENT 'Rejected rows (unreadable stream messages and impossible trips) with the reason'
TBLPROPERTIES ('delta.feature.timestampNtz' = 'supported')
AS
SELECT * FROM stream_unreadable
UNION ALL
SELECT
  CASE WHEN dropoff_datetime <= pickup_datetime THEN 'dropoff_not_after_pickup'
       ELSE 'trip_time_not_positive' END AS reject_reason,
  source,
  event_id,
  hvfhs_license_num,
  pickup_datetime,
  dropoff_datetime,
  trip_time,
  CAST(NULL AS STRING) AS raw_json,
  CAST(NULL AS INT)    AS kafka_partition,
  CAST(NULL AS BIGINT) AS kafka_offset,
  ingested_at
FROM trips_dedup
WHERE NOT (dropoff_datetime > pickup_datetime AND trip_time > 0);