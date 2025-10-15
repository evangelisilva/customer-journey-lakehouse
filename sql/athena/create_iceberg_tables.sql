-- To use on AWS later. Replace YOUR_BUCKET.
CREATE DATABASE IF NOT EXISTS cj_lakehouse;
CREATE TABLE IF NOT EXISTS cj_lakehouse.fact_events (
  event_id string,
  event_time timestamp,
  event_date date,
  session_id string,
  user_id string,
  product_id string,
  event_type string,
  price double,
  device string,
  country string
)
PARTITIONED BY (event_date)
LOCATION 's3://YOUR_BUCKET/gold/fact_events/'
TBLPROPERTIES ('table_type'='ICEBERG','format'='parquet');
