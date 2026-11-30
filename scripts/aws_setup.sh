#!/usr/bin/env bash
# Creates the AWS resources for the seller identity lakehouse:
#   1. A private, encrypted S3 bucket with lifecycle rules
#   2. A Glue database (the catalog Athena reads)
#   3. An Athena workgroup with a per-query scan limit
#   4. Athena tables from sql/athena/ddl/
#
# Uses whatever AWS credentials the AWS CLI already has (aws configure,
# an SSO profile, or a role). No keys are read or stored by this script.
#
# Usage:
#   export LAKEHOUSE_BUCKET=my-unique-bucket-name
#   ./scripts/aws_setup.sh
#
# Preview every command without touching AWS:
#   DRY_RUN=1 LAKEHOUSE_BUCKET=example-bucket ./scripts/aws_setup.sh
#
# Optional settings (defaults in brackets):
#   AWS_REGION [us-east-1]  LAKEHOUSE_PREFIX [lakehouse]
#   GLUE_DATABASE [seller_identity]  ATHENA_WORKGROUP [seller-identity]
#   ATHENA_BYTES_LIMIT [1073741824]  (1 GB scanned per query at most)

set -euo pipefail

: "${LAKEHOUSE_BUCKET:?Set LAKEHOUSE_BUCKET to a globally unique bucket name}"
AWS_REGION="${AWS_REGION:-us-east-1}"
LAKEHOUSE_PREFIX="${LAKEHOUSE_PREFIX:-lakehouse}"
GLUE_DATABASE="${GLUE_DATABASE:-seller_identity}"
ATHENA_WORKGROUP="${ATHENA_WORKGROUP:-seller-identity}"
ATHENA_BYTES_LIMIT="${ATHENA_BYTES_LIMIT:-1073741824}"
DRY_RUN="${DRY_RUN:-0}"

S3_ROOT="s3://${LAKEHOUSE_BUCKET}/${LAKEHOUSE_PREFIX}"
RESULTS="s3://${LAKEHOUSE_BUCKET}/athena-results/"
DDL_DIR="$(cd "$(dirname "$0")/.." && pwd)/sql/athena/ddl"

run() {
  if [[ "$DRY_RUN" == "1" ]]; then
    echo "[dry-run] $(printf '%q ' "$@")"
  else
    "$@"
  fi
}

say() { echo "==> $*"; }

# True when the resource already exists. Always false in a dry run, so the
# preview shows every create command.
already() {
  [[ "$DRY_RUN" != "1" ]] && "$@" > /dev/null 2>&1
}

if [[ "$DRY_RUN" != "1" ]]; then
  say "Checking AWS credentials"
  aws sts get-caller-identity --query Arn --output text
fi

say "Creating bucket ${LAKEHOUSE_BUCKET} in ${AWS_REGION}"
if already aws s3api head-bucket --bucket "$LAKEHOUSE_BUCKET"; then
  echo "    (bucket already exists and is yours)"
elif [[ "$AWS_REGION" == "us-east-1" ]]; then
  run aws s3api create-bucket --bucket "$LAKEHOUSE_BUCKET" --region "$AWS_REGION"
else
  run aws s3api create-bucket --bucket "$LAKEHOUSE_BUCKET" --region "$AWS_REGION" \
    --create-bucket-configuration "LocationConstraint=${AWS_REGION}"
fi

say "Blocking all public access"
run aws s3api put-public-access-block --bucket "$LAKEHOUSE_BUCKET" \
  --public-access-block-configuration \
  "BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true"

say "Turning on default encryption (SSE-S3)"
run aws s3api put-bucket-encryption --bucket "$LAKEHOUSE_BUCKET" \
  --server-side-encryption-configuration \
  '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"},"BucketKeyEnabled":true}]}'

say "Adding lifecycle rules (old query results, raw landing files, failed uploads)"
run aws s3api put-bucket-lifecycle-configuration --bucket "$LAKEHOUSE_BUCKET" \
  --lifecycle-configuration "{
    \"Rules\": [
      {\"ID\": \"expire-athena-results\", \"Status\": \"Enabled\",
       \"Filter\": {\"Prefix\": \"athena-results/\"}, \"Expiration\": {\"Days\": 7}},
      {\"ID\": \"expire-landing\", \"Status\": \"Enabled\",
       \"Filter\": {\"Prefix\": \"${LAKEHOUSE_PREFIX}/landing/\"}, \"Expiration\": {\"Days\": 30}},
      {\"ID\": \"abort-incomplete-uploads\", \"Status\": \"Enabled\",
       \"Filter\": {\"Prefix\": \"\"}, \"AbortIncompleteMultipartUpload\": {\"DaysAfterInitiation\": 1}}
    ]}"

say "Creating Glue database ${GLUE_DATABASE}"
if already aws glue get-database --region "$AWS_REGION" --name "$GLUE_DATABASE"; then
  echo "    (database already exists)"
else
  run aws glue create-database --region "$AWS_REGION" \
    --database-input "{\"Name\": \"${GLUE_DATABASE}\", \"Description\": \"Seller identity lakehouse\"}"
fi

say "Creating Athena workgroup ${ATHENA_WORKGROUP} (scan limit ${ATHENA_BYTES_LIMIT} bytes per query)"
if already aws athena get-work-group --region "$AWS_REGION" --work-group "$ATHENA_WORKGROUP"; then
  echo "    (workgroup already exists)"
else
  run aws athena create-work-group --region "$AWS_REGION" --name "$ATHENA_WORKGROUP" \
  --configuration "{
    \"ResultConfiguration\": {\"OutputLocation\": \"${RESULTS}\",
      \"EncryptionConfiguration\": {\"EncryptionOption\": \"SSE_S3\"}},
    \"EnforceWorkGroupConfiguration\": true,
    \"PublishCloudWatchMetricsEnabled\": true,
    \"BytesScannedCutoffPerQuery\": ${ATHENA_BYTES_LIMIT}}"
fi

wait_for_query() {
  local id="$1" state
  while true; do
    state=$(aws athena get-query-execution --region "$AWS_REGION" --query-execution-id "$id" \
      --query 'QueryExecution.Status.State' --output text)
    case "$state" in
      SUCCEEDED) return 0 ;;
      FAILED|CANCELLED)
        aws athena get-query-execution --region "$AWS_REGION" --query-execution-id "$id" \
          --query 'QueryExecution.Status.StateChangeReason' --output text >&2
        return 1 ;;
      *) sleep 1 ;;
    esac
  done
}

say "Creating Athena tables from ${DDL_DIR}"
for file in "$DDL_DIR"/*.sql; do
  sql=$(sed -e "s|\${LAKEHOUSE_S3_ROOT}|${S3_ROOT}|g" -e "s|seller_identity\.|${GLUE_DATABASE}.|g" "$file")
  echo "    $(basename "$file")"
  if [[ "$DRY_RUN" == "1" ]]; then
    echo "      ${sql//$'\n'/$'\n'      }"
  else
    id=$(aws athena start-query-execution --region "$AWS_REGION" --work-group "$ATHENA_WORKGROUP" \
      --query-string "$sql" --query QueryExecutionId --output text)
    wait_for_query "$id"
  fi
done

say "Done. Run the pipeline against S3 with:"
echo "    LAKEHOUSE_DATA_DIR=${S3_ROOT} python run_pipeline.py"
echo "Then query in the Athena console (workgroup ${ATHENA_WORKGROUP}, database ${GLUE_DATABASE})."
