CREATE EXTERNAL TABLE IF NOT EXISTS seller_identity.silver_seller_entities (
  `seller_id` string,
  `entity_id` string,
  `accounts_per_entity` bigint,
  `first_name` string,
  `last_name` string,
  `match_evidence` string,
  `matched_on` string
)
STORED AS PARQUET
LOCATION '${LAKEHOUSE_S3_ROOT}/silver/seller_entities/'
TBLPROPERTIES ('parquet.compression'='SNAPPY');
