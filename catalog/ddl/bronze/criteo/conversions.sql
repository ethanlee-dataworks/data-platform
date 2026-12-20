CREATE TABLE IF NOT EXISTS bronze.criteo.conversions (
  conversion_id BIGINT COMMENT 'Not unique: different users can share one',
  user_id BIGINT,
  campaign_id BIGINT,
  conversion_ts TIMESTAMP,
  criteo_attributed INT COMMENT '1 when the advertiser credited Criteo',
  dt DATE COMMENT 'Landing partition the row came from',
  _source_file STRING,
  _ingested_at TIMESTAMP
)
USING ICEBERG
PARTITIONED BY (dt)
TBLPROPERTIES ('format-version' = '2')
