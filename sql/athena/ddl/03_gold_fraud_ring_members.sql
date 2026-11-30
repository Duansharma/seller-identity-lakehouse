CREATE EXTERNAL TABLE IF NOT EXISTS seller_identity.gold_fraud_ring_members (
  `seller_id` string,
  `entity_id` string,
  `ring_id` string
)
STORED AS PARQUET
LOCATION '${LAKEHOUSE_S3_ROOT}/gold/fraud_ring_members/'
TBLPROPERTIES ('parquet.compression'='SNAPPY');
