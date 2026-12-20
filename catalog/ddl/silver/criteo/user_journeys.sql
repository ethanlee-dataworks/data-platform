CREATE TABLE IF NOT EXISTS silver.criteo.user_journeys (
  conversion_key STRING COMMENT 'Primary key with touch_id',
  touch_id STRING COMMENT 'click_id, or impression_id for a view',
  touch_type STRING COMMENT 'click or view (an impression without a click)',
  impression_id STRING,
  touch_ts TIMESTAMP,
  lag_s BIGINT COMMENT 'Seconds from the touch to the conversion',
  click_seq INT COMMENT 'Order of the click, from 1. NULL for a view',
  clicks_in_journey INT,
  views_in_journey INT,
  journey_start_ts TIMESTAMP COMMENT 'Touches at or before this are left out',
  conversion_ts TIMESTAMP,
  user_id BIGINT,
  campaign_id BIGINT,
  criteo_attributed BOOLEAN
)
USING ICEBERG
PARTITIONED BY (DAYS (conversion_ts))
TBLPROPERTIES ('format-version' = '2')
