CREATE EXTERNAL TABLE IF NOT EXISTS seller_identity.gold_fraud_rings (
  `ring_id` string,
  `ring_size` bigint,
  `ring_people` bigint,
  `ring_addresses` bigint,
  `ring_bank_accounts` bigint,
  `ring_devices` bigint,
  `first_signup` timestamp,
  `last_signup` timestamp,
  `ring_signup_span_hours` double,
  `link_types` string,
  `links` bigint,
  `is_suspicious_ring` boolean,
  `ring_reason` string
)
STORED AS PARQUET
LOCATION '${LAKEHOUSE_S3_ROOT}/gold/fraud_rings/'
TBLPROPERTIES ('parquet.compression'='SNAPPY');
