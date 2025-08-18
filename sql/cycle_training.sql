CREATE OR REPLACE TABLE `${PROJECT_ID}.${WORKDATASET}.cycle_training` AS
SELECT
  duration AS target_seconds,
  EXTRACT(HOUR FROM start_date) AS start_hour,
  EXTRACT(DAYOFWEEK FROM start_date) AS day_of_week,
  CASE WHEN EXTRACT(DAYOFWEEK FROM start_date) IN (1,7) THEN 1 ELSE 0 END AS is_weekend
FROM `bigquery-public-data.london_bicycles.cycle_hire`
WHERE duration BETWEEN 60 AND 7200;  -- 1 min to 2 hours
