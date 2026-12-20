CREATE TABLE IF NOT EXISTS bronze.criteo.clicks (
  click_id STRING,
  impression_id STRING,
  event_ts TIMESTAMP,
  user_id BIGINT,
  campaign_id BIGINT,
  dt DATE COMMENT 'Landing partition the row came from',
  _source_file STRING,
  _ingested_at TIMESTAMP
)
USING ICEBERG
PARTITIONED BY (dt)
TBLPROPERTIES ('format-version' = '2')
