CREATE TABLE IF NOT EXISTS silver.criteo.impressions (
  impression_id STRING COMMENT 'Primary key',
  event_ts TIMESTAMP,
  user_id BIGINT,
  campaign_id BIGINT,
  cost DOUBLE COMMENT 'Scaled by Criteo, not a real amount',
  cpo DOUBLE COMMENT 'Scaled by Criteo, not a real amount',
  time_since_last_click_s BIGINT COMMENT 'NULL if no earlier click',
  is_clicked BOOLEAN,
  cat1 BIGINT,
  cat2 BIGINT,
  cat3 BIGINT,
  cat4 BIGINT,
  cat5 BIGINT,
  cat6 BIGINT,
  cat7 BIGINT,
  cat8 BIGINT,
  cat9 BIGINT,
  _ingested_at TIMESTAMP
)
USING ICEBERG
PARTITIONED BY (DAYS (event_ts))
TBLPROPERTIES ('format-version' = '2')
