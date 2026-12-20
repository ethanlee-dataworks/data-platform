CREATE TABLE IF NOT EXISTS silver.criteo.conversions (
  conversion_key STRING COMMENT 'Primary key, conversion_id:user_id',
  conversion_id BIGINT COMMENT 'Not unique: different users can share one',
  user_id BIGINT,
  campaign_id BIGINT,
  conversion_ts TIMESTAMP,
  criteo_attributed BOOLEAN COMMENT 'The advertiser credited Criteo',
  _source_file STRING,
  _ingested_at TIMESTAMP
)
USING ICEBERG
PARTITIONED BY (DAYS (conversion_ts))
TBLPROPERTIES ('format-version' = '2')
