#!/usr/bin/env bash
# Deletes everything aws_setup.sh created, so nothing keeps costing money:
# the Athena workgroup, the Glue database and its tables, and the S3
# bucket with all of its data.
#
# Usage:
#   export LAKEHOUSE_BUCKET=my-unique-bucket-name
#   ./scripts/aws_teardown.sh          # asks before deleting
#   ./scripts/aws_teardown.sh --yes    # no prompt
#
# Preview without touching AWS:
#   DRY_RUN=1 LAKEHOUSE_BUCKET=example-bucket ./scripts/aws_teardown.sh --yes

set -euo pipefail

: "${LAKEHOUSE_BUCKET:?Set LAKEHOUSE_BUCKET to the bucket created by aws_setup.sh}"
AWS_REGION="${AWS_REGION:-us-east-1}"
GLUE_DATABASE="${GLUE_DATABASE:-seller_identity}"
ATHENA_WORKGROUP="${ATHENA_WORKGROUP:-seller-identity}"
DRY_RUN="${DRY_RUN:-0}"

run() {
  if [[ "$DRY_RUN" == "1" ]]; then
    echo "[dry-run] $(printf '%q ' "$@")"
  else
    "$@"
  fi
}

say() { echo "==> $*"; }

if [[ "${1:-}" != "--yes" ]]; then
  echo "This permanently deletes bucket s3://${LAKEHOUSE_BUCKET} and all its data,"
  echo "Glue database ${GLUE_DATABASE} and Athena workgroup ${ATHENA_WORKGROUP}."
  read -r -p "Type the bucket name to confirm: " answer
  [[ "$answer" == "$LAKEHOUSE_BUCKET" ]] || { echo "Cancelled."; exit 1; }
fi

say "Deleting Athena workgroup ${ATHENA_WORKGROUP}"
run aws athena delete-work-group --region "$AWS_REGION" --work-group "$ATHENA_WORKGROUP" \
  --recursive-delete-option || echo "    (not found)"

say "Deleting Glue database ${GLUE_DATABASE} and its tables"
run aws glue delete-database --region "$AWS_REGION" --name "$GLUE_DATABASE" || echo "    (not found)"

say "Emptying and deleting bucket ${LAKEHOUSE_BUCKET}"
run aws s3 rm "s3://${LAKEHOUSE_BUCKET}" --recursive --region "$AWS_REGION"
run aws s3api delete-bucket --bucket "$LAKEHOUSE_BUCKET" --region "$AWS_REGION"

say "Done. Nothing from this project is left in the account."
