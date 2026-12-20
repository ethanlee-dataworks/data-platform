CREATE TABLE IF NOT EXISTS bronze.criteo.impressions (
  impression_id STRING,
  event_ts TIMESTAMP,
  user_id BIGINT,
  campaign_id BIGINT,
  cost DOUBLE COMMENT 'Scaled by Criteo, not a real amount',
  cpo DOUBLE COMMENT 'Scaled by Criteo, not a real amount',
  time_since_last_click BIGINT COMMENT 'Seconds, -1 if no earlier click',
  cat1 BIGINT,
  cat2 BIGINT,
  cat3 BIGINT,
  cat4 BIGINT,
  cat5 BIGINT,
  cat6 BIGINT,
  cat7 BIGINT,
  cat8 BIGINT,
  cat9 BIGINT,
  dt DATE COMMENT 'Landing partition the row came from',
  _source_file STRING,
  _ingested_at TIMESTAMP
)
USING ICEBERG
PARTITIONED BY (dt)
TBLPROPERTIES ('format-version' = '2')
