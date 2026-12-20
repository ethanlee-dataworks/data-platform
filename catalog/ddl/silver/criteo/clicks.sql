CREATE TABLE IF NOT EXISTS silver.criteo.clicks (
  click_id STRING COMMENT 'Primary key',
  impression_id STRING,
  event_ts TIMESTAMP,
  user_id BIGINT,
  campaign_id BIGINT,
  _ingested_at TIMESTAMP
)
USING ICEBERG
PARTITIONED BY (DAYS (event_ts))
TBLPROPERTIES ('format-version' = '2')
