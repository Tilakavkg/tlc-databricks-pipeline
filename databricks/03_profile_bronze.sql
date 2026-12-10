-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 03 · Profile Bronze batch data
-- MAGIC Read-only checks on `trips_batch` to decide the Silver cleaning rules.
-- MAGIC Nothing here changes any table. Each cell is one query; run all and note the results.

-- COMMAND ----------

-- 1. Overview and date range (expect pickups only in Sep and Oct 2025)
SELECT
  count(*)                       AS total_rows,
  min(pickup_datetime)           AS min_pickup,
  max(pickup_datetime)           AS max_pickup,
  min(dropoff_datetime)          AS min_dropoff,
  max(dropoff_datetime)          AS max_dropoff,
  count_if(pickup_datetime < '2025-09-01' OR pickup_datetime >= '2025-11-01') AS pickup_outside_sep_oct
FROM workspace.tlc_bronze.trips_batch;

-- COMMAND ----------

-- 2. Null counts
SELECT
  count_if(hvfhs_license_num    IS NULL) AS null_license,
  count_if(dispatching_base_num IS NULL) AS null_dispatching_base,
  count_if(originating_base_num IS NULL) AS null_originating_base,
  count_if(request_datetime     IS NULL) AS null_request_ts,
  count_if(on_scene_datetime    IS NULL) AS null_on_scene_ts,
  count_if(pickup_datetime      IS NULL) AS null_pickup_ts,
  count_if(dropoff_datetime     IS NULL) AS null_dropoff_ts,
  count_if(PULocationID         IS NULL) AS null_pu_zone,
  count_if(DOLocationID         IS NULL) AS null_do_zone,
  count_if(trip_miles           IS NULL) AS null_miles,
  count_if(trip_time            IS NULL) AS null_trip_time,
  count_if(base_passenger_fare  IS NULL) AS null_fare,
  count_if(driver_pay           IS NULL) AS null_driver_pay,
  count_if(tips                 IS NULL) AS null_tips,
  count_if(airport_fee          IS NULL) AS null_airport_fee,
  count_if(cbd_congestion_fee   IS NULL) AS null_cbd_fee
FROM workspace.tlc_bronze.trips_batch;

-- COMMAND ----------

-- 3. Logical problems
SELECT
  count_if(dropoff_datetime <= pickup_datetime)                  AS dropoff_not_after_pickup,
  count_if(pickup_datetime < request_datetime)                   AS pickup_before_request,
  count_if(trip_time <= 0)                                       AS trip_time_zero_or_neg,
  count_if(trip_miles <= 0)                                      AS miles_zero_or_neg,
  count_if(base_passenger_fare <= 0)                             AS fare_zero_or_neg,
  count_if(driver_pay < 0)                                       AS driver_pay_negative,
  count_if(tips < 0)                                             AS tips_negative,
  count_if(tolls < 0)                                            AS tolls_negative,
  count_if(abs(trip_time - timestampdiff(SECOND, pickup_datetime, dropoff_datetime)) > 60)
                                                                 AS trip_time_vs_timestamps_off_by_60s
FROM workspace.tlc_bronze.trips_batch;

-- COMMAND ----------

-- 4. Zone IDs that do not exist in the zone lookup
SELECT
  count_if(pz.LocationID IS NULL) AS unknown_pickup_zone,
  count_if(dz.LocationID IS NULL) AS unknown_dropoff_zone
FROM workspace.tlc_bronze.trips_batch t
LEFT JOIN workspace.tlc_bronze.taxi_zones pz ON t.PULocationID = pz.LocationID
LEFT JOIN workspace.tlc_bronze.taxi_zones dz ON t.DOLocationID = dz.LocationID;

-- COMMAND ----------

-- 5. Outliers: percentiles (median, 99th, 99.9th) and maximums
SELECT
  percentile_approx(trip_miles,          array(0.5, 0.99, 0.999)) AS miles_p50_p99_p999,
  max(trip_miles)                                                 AS miles_max,
  percentile_approx(trip_time,           array(0.5, 0.99, 0.999)) AS seconds_p50_p99_p999,
  max(trip_time)                                                  AS seconds_max,
  percentile_approx(base_passenger_fare, array(0.5, 0.99, 0.999)) AS fare_p50_p99_p999,
  max(base_passenger_fare)                                        AS fare_max,
  percentile_approx(driver_pay,          array(0.5, 0.99, 0.999)) AS driver_pay_p50_p99_p999,
  max(driver_pay)                                                 AS driver_pay_max
FROM workspace.tlc_bronze.trips_batch;

-- COMMAND ----------

-- 6. Exact duplicate trips inside the batch data (this one scans a lot; give it a minute)
SELECT count(*) AS duplicate_groups, sum(n - 1) AS extra_rows
FROM (
  SELECT count(*) AS n
  FROM workspace.tlc_bronze.trips_batch
  GROUP BY hvfhs_license_num, pickup_datetime, dropoff_datetime, PULocationID, DOLocationID, driver_pay
  HAVING count(*) > 1
);

-- COMMAND ----------

-- 7. Values in the Y/N flag columns
SELECT 'shared_request_flag' AS col, shared_request_flag AS value, count(*) AS n FROM workspace.tlc_bronze.trips_batch GROUP BY 2
UNION ALL
SELECT 'shared_match_flag',   shared_match_flag,   count(*) FROM workspace.tlc_bronze.trips_batch GROUP BY 2
UNION ALL
SELECT 'access_a_ride_flag',  access_a_ride_flag,  count(*) FROM workspace.tlc_bronze.trips_batch GROUP BY 2
UNION ALL
SELECT 'wav_request_flag',    wav_request_flag,    count(*) FROM workspace.tlc_bronze.trips_batch GROUP BY 2
UNION ALL
SELECT 'wav_match_flag',      wav_match_flag,      count(*) FROM workspace.tlc_bronze.trips_batch GROUP BY 2
ORDER BY 1, 3 DESC;

-- COMMAND ----------

-- 8. Stream side: distinct event ids across ALL loads vs total rows
SELECT
  count(*) AS total_rows,
  count(DISTINCT get_json_object(value_json, '$.event_id')) AS distinct_event_ids,
  count_if(get_json_object(value_json, '$.event_id') IS NULL) AS no_event_id
FROM workspace.tlc_bronze.trips_stream;