CREATE TABLE IF NOT EXISTS silver.criteo.attribution (
  conversion_key STRING COMMENT 'Primary key with click_id and model',
  click_id STRING,
  model STRING COMMENT 'last_click, first_click, linear or time_decay_7d',
  credit DOUBLE COMMENT 'Above 0. Adds up to 1 per conversion and model',
  touch_ts TIMESTAMP,
  touch_date DATE,
  lag_s BIGINT COMMENT 'Seconds from the click to the conversion',
  conversion_ts TIMESTAMP,
  user_id BIGINT,
  campaign_id BIGINT,
  criteo_attributed BOOLEAN
)
USING ICEBERG
PARTITIONED BY (DAYS (conversion_ts))
TBLPROPERTIES ('format-version' = '2')
