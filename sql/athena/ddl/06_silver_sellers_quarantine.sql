CREATE EXTERNAL TABLE IF NOT EXISTS seller_identity.silver_sellers_quarantine (
  `seller_id` string,
  `business_name` string,
  `full_name` string,
  `email` string,
  `phone` string,
  `street` string,
  `city` string,
  `state` string,
  `country` string,
  `bank_account` string,
  `device_id` string,
  `ip_address` string,
  `signup_ts` timestamp,
  `signup_ts_raw` string,
  `signup_date` date,
  `failed_checks` string,
  `_quarantined_at` timestamp
)
STORED AS PARQUET
LOCATION '${LAKEHOUSE_S3_ROOT}/silver/sellers_quarantine/'
TBLPROPERTIES ('parquet.compression'='SNAPPY');
