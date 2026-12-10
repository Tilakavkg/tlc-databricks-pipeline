-- Gold layer (Lakeflow Spark Declarative Pipeline source file)
--
-- Business-ready tables for the dashboard, built from Silver:
--   gold_daily_summary       one row per day and company
--   gold_hourly_zone_demand  one row per day, hour and pickup zone
--   gold_zone_summary        one row per pickup zone
--   gold_borough_flows       one row per pickup borough and dropoff borough
--   gold_data_quality        row counts per quality check, so the dashboard can show pipeline health
--
-- Conventions:
--   * Outliers (is_outlier) are excluded from every business table, but counted in gold_data_quality.
--   * Averages of fares skip zero-fare trips, so free or cancelled trips do not drag them down.
--   * Company names come from the TLC data dictionary (HV0002 Juno, HV0003 Uber, HV0004 Via, HV0005 Lyft).
--   * Days that only exist in the streamed slice are partial: see is_complete_day.

-- ---------------------------------------------------------------------------
-- Shared prepared view: Silver trips + zone names + company, outliers removed
-- ---------------------------------------------------------------------------
CREATE TEMPORARY VIEW trips_enriched AS
SELECT
  t.pickup_date,
  hour(t.pickup_datetime)                AS pickup_hour,
  weekday(t.pickup_date) + 1             AS day_of_week_num,   -- 1 = Monday ... 7 = Sunday
  date_format(t.pickup_date, 'E')        AS day_of_week,       -- Mon, Tue, ...
  CASE t.hvfhs_license_num
    WHEN 'HV0002' THEN 'Juno'
    WHEN 'HV0003' THEN 'Uber'
    WHEN 'HV0004' THEN 'Via'
    WHEN 'HV0005' THEN 'Lyft'
    ELSE 'Other'
  END                                    AS company,
  t.PULocationID,
  pz.Zone                                AS pickup_zone,
  pz.Borough                             AS pickup_borough,
  pz.service_zone                        AS pickup_service_zone,
  dz.Borough                             AS dropoff_borough,
  t.trip_miles,
  t.trip_seconds,
  t.base_passenger_fare,
  t.tips,
  t.driver_pay,
  t.airport_fee,
  t.congestion_surcharge,
  t.cbd_congestion_fee,
  t.wait_seconds,
  t.shared_match,
  t.is_zero_fare,
  t.source
FROM workspace.tlc_silver.silver_trips t
LEFT JOIN workspace.tlc_bronze.taxi_zones pz ON t.PULocationID = pz.LocationID
LEFT JOIN workspace.tlc_bronze.taxi_zones dz ON t.DOLocationID = dz.LocationID
WHERE NOT t.is_outlier;

-- ---------------------------------------------------------------------------
-- 1. Daily summary by company
-- ---------------------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW workspace.tlc_gold.gold_daily_summary
COMMENT 'Daily trips, fares, tips, driver pay and fees per company (outliers excluded)'
AS
SELECT
  pickup_date,
  company,
  count(*)                                                              AS trips,
  count_if(source = 'batch')                                            AS batch_trips,
  count_if(source = 'stream')                                           AS stream_trips,
  (count_if(source = 'stream') = 0)                                     AS is_complete_day,
  round(sum(trip_miles), 1)                                             AS total_miles,
  round(avg(trip_seconds) / 60.0, 2)                                    AS avg_trip_minutes,
  round(avg(CASE WHEN NOT is_zero_fare THEN base_passenger_fare END), 2) AS avg_fare,
  round(sum(base_passenger_fare), 2)                                    AS total_base_fare,
  round(sum(tips), 2)                                                   AS total_tips,
  round(sum(tips) / nullif(sum(base_passenger_fare), 0), 4)             AS tip_rate,
  round(avg(CASE WHEN tips > 0 THEN 1.0 ELSE 0.0 END), 4)               AS share_trips_tipped,
  round(sum(driver_pay), 2)                                             AS total_driver_pay,
  count_if(airport_fee > 0)                                             AS airport_trips,
  round(sum(airport_fee), 2)                                            AS total_airport_fees,
  round(sum(congestion_surcharge), 2)                                   AS total_congestion_surcharge,
  round(sum(cbd_congestion_fee), 2)                                     AS total_cbd_congestion_fee,
  round(avg(wait_seconds) / 60.0, 2)                                    AS avg_wait_minutes,
  round(avg(CASE WHEN shared_match THEN 1.0 ELSE 0.0 END), 4)           AS share_shared_rides
FROM trips_enriched
GROUP BY pickup_date, company;

-- ---------------------------------------------------------------------------
-- 2. Hourly demand by pickup zone (feeds the demand heatmap)
-- ---------------------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW workspace.tlc_gold.gold_hourly_zone_demand
COMMENT 'Trips, wait time and fares per day, hour and pickup zone (outliers excluded)'
AS
SELECT
  pickup_date,
  pickup_hour,
  day_of_week_num,
  day_of_week,
  PULocationID,
  pickup_zone,
  pickup_borough,
  count(*)                                                              AS trips,
  round(avg(wait_seconds) / 60.0, 2)                                    AS avg_wait_minutes,
  round(avg(CASE WHEN NOT is_zero_fare THEN base_passenger_fare END), 2) AS avg_fare,
  round(avg(trip_seconds) / 60.0, 2)                                    AS avg_trip_minutes
FROM trips_enriched
GROUP BY pickup_date, pickup_hour, day_of_week_num, day_of_week,
         PULocationID, pickup_zone, pickup_borough;

-- ---------------------------------------------------------------------------
-- 3. Zone summary
-- ---------------------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW workspace.tlc_gold.gold_zone_summary
COMMENT 'Per pickup zone: trips, share of all trips, fares, tips, distance, wait and airport trips'
AS
SELECT
  PULocationID,
  pickup_zone,
  pickup_borough,
  pickup_service_zone,
  count(*)                                                              AS trips,
  round(count(*) / sum(count(*)) OVER (), 6)                            AS share_of_trips,
  round(avg(CASE WHEN NOT is_zero_fare THEN base_passenger_fare END), 2) AS avg_fare,
  round(sum(tips) / nullif(sum(base_passenger_fare), 0), 4)             AS tip_rate,
  round(avg(trip_miles), 2)                                             AS avg_trip_miles,
  round(avg(wait_seconds) / 60.0, 2)                                    AS avg_wait_minutes,
  count_if(airport_fee > 0)                                             AS airport_trips
FROM trips_enriched
GROUP BY PULocationID, pickup_zone, pickup_borough, pickup_service_zone;

-- ---------------------------------------------------------------------------
-- 4. Borough to borough flows
-- ---------------------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW workspace.tlc_gold.gold_borough_flows
COMMENT 'Trip counts, average fare and distance for each pickup borough and dropoff borough pair'
AS
SELECT
  pickup_borough,
  dropoff_borough,
  count(*)                                                              AS trips,
  round(avg(CASE WHEN NOT is_zero_fare THEN base_passenger_fare END), 2) AS avg_fare,
  round(avg(trip_miles), 2)                                             AS avg_trip_miles
FROM trips_enriched
GROUP BY pickup_borough, dropoff_borough;

-- ---------------------------------------------------------------------------
-- 5. Data quality: long format (date, source, check, rows)
--    Silver flag counts per day and source, plus quarantine reasons (no date).
--    Uses ALL Silver trips, outliers included, so the outlier count is visible here.
-- ---------------------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW workspace.tlc_gold.gold_data_quality
COMMENT 'Row counts per data quality check and source, for the pipeline health page'
AS
WITH daily AS (
  SELECT
    pickup_date,
    source,
    count(*)                              AS trips_total,
    count_if(request_after_pickup)        AS request_after_pickup,
    count_if(is_zero_miles)               AS zero_miles,
    count_if(is_zero_fare)                AS zero_fare,
    count_if(is_negative_driver_pay)      AS negative_driver_pay,
    count_if(trip_time_mismatch)          AS trip_time_mismatch,
    count_if(is_outlier)                  AS outliers
  FROM workspace.tlc_silver.silver_trips
  GROUP BY pickup_date, source
)
SELECT
  pickup_date,
  source,
  stack(7,
    'trips_total',          trips_total,
    'request_after_pickup', request_after_pickup,
    'zero_miles',           zero_miles,
    'zero_fare',            zero_fare,
    'negative_driver_pay',  negative_driver_pay,
    'trip_time_mismatch',   trip_time_mismatch,
    'outliers',             outliers
  ) AS (check_name, row_count)
FROM daily
UNION ALL
SELECT
  CAST(NULL AS DATE)                      AS pickup_date,
  source,
  concat('quarantine: ', reject_reason)   AS check_name,
  count(*)                                AS row_count
FROM workspace.tlc_silver.silver_quarantine
GROUP BY source, reject_reason;