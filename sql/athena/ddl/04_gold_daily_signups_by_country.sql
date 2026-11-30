CREATE EXTERNAL TABLE IF NOT EXISTS seller_identity.gold_daily_signups_by_country (
  `signup_date` date,
  `country` string,
  `new_sellers` bigint
)
STORED AS PARQUET
LOCATION '${LAKEHOUSE_S3_ROOT}/gold/daily_signups_by_country/'
TBLPROPERTIES ('parquet.compression'='SNAPPY');
