CREATE EXTERNAL TABLE IF NOT EXISTS seller_identity.quality_runs (
  `run_at` string,
  `status` string,
  `row_counts` struct<bronze_rows:bigint,after_dedup_rows:bigint,silver_rows:bigint,quarantined_rows:bigint,duplicates_removed:bigint>,
  `row_check_failures` map<string,bigint>,
  `table_checks` array<struct<`check`:string,value:double,threshold:double,passed:boolean>>
)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
LOCATION '${LAKEHOUSE_S3_ROOT}/quality_reports/runs/';
