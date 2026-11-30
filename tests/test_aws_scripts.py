"""Checks the AWS setup and teardown scripts and the IAM policies.

The scripts run in DRY_RUN mode, which prints every AWS command instead
of running it, so no AWS account or CLI is needed.
"""

import json
import re
import subprocess
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS = PROJECT_ROOT / "scripts"
DDL_FILES = sorted((PROJECT_ROOT / "sql" / "athena" / "ddl").glob("*.sql"))
POLICIES = sorted((PROJECT_ROOT / "infra" / "iam").glob("*.json"))


def dry_run(script, *args, extra_env=None, stdin=None):
    env = {"PATH": "/usr/bin:/bin", "DRY_RUN": "1", "LAKEHOUSE_BUCKET": "example-bucket", **(extra_env or {})}
    return subprocess.run(["bash", str(SCRIPTS / script), *args], env=env, input=stdin,
                          capture_output=True, text=True, timeout=60)


@pytest.fixture(scope="module")
def setup_output():
    result = dry_run("aws_setup.sh")
    assert result.returncode == 0, result.stderr
    return result.stdout


def test_setup_needs_a_bucket_name():
    result = subprocess.run(["bash", str(SCRIPTS / "aws_setup.sh")], env={"PATH": "/usr/bin:/bin", "DRY_RUN": "1"},
                            capture_output=True, text=True)
    assert result.returncode != 0
    assert "LAKEHOUSE_BUCKET" in result.stderr


def test_setup_locks_down_the_bucket(setup_output):
    assert "put-public-access-block" in setup_output
    assert "BlockPublicPolicy=true" in setup_output
    assert "put-bucket-encryption" in setup_output
    assert "put-bucket-lifecycle-configuration" in setup_output


def test_setup_limits_athena_scans(setup_output):
    assert '"BytesScannedCutoffPerQuery": 1073741824' in setup_output
    assert "s3://example-bucket/athena-results/" in setup_output


def test_setup_creates_every_table_with_real_locations(setup_output):
    assert DDL_FILES
    for ddl in DDL_FILES:
        assert ddl.name in setup_output
    assert "${LAKEHOUSE_S3_ROOT}" not in setup_output
    assert "LOCATION 's3://example-bucket/lakehouse/gold/seller_risk_features/'" in setup_output


def test_setup_respects_custom_names():
    result = dry_run("aws_setup.sh", extra_env={"GLUE_DATABASE": "fraud_dev", "AWS_REGION": "eu-west-1",
                                                "LAKEHOUSE_PREFIX": "dev"})
    assert "LocationConstraint=eu-west-1" in result.stdout
    assert "fraud_dev.gold_fraud_rings" in result.stdout
    assert "s3://example-bucket/dev/gold/fraud_rings/" in result.stdout


def test_teardown_asks_for_confirmation():
    result = dry_run("aws_teardown.sh", stdin="wrong-name\n")
    assert result.returncode != 0
    assert "Cancelled" in result.stdout
    assert "delete-bucket" not in result.stdout


def test_teardown_deletes_everything_setup_created():
    out = dry_run("aws_teardown.sh", "--yes").stdout
    for command in ("delete-work-group", "delete-database", "s3 rm s3://example-bucket --recursive", "delete-bucket"):
        assert command in out


@pytest.mark.parametrize("policy_file", POLICIES, ids=[p.stem for p in POLICIES])
def test_iam_policy_is_valid_and_scoped(policy_file):
    text = policy_file.read_text()
    policy = json.loads(text)
    assert policy["Version"] == "2012-10-17"
    assert not re.search(r"\b\d{12}\b", text), "no real account IDs in the repo"
    for statement in policy["Statement"]:
        assert statement["Effect"] == "Allow"
        actions = statement["Action"] if isinstance(statement["Action"], list) else [statement["Action"]]
        assert not any(a.endswith(":*") or a == "*" for a in actions), "no wildcard actions"
        if statement["Resource"] == "*":
            assert actions == ["sts:GetCallerIdentity"], "only identity checks may use Resource *"


def test_pipeline_policy_cannot_delete_the_bucket_or_catalog():
    policy = json.loads((PROJECT_ROOT / "infra" / "iam" / "pipeline_policy.json").read_text())
    actions = {a for s in policy["Statement"] for a in s["Action"]}
    assert not actions & {"s3:DeleteBucket", "glue:DeleteDatabase", "glue:DeleteTable", "athena:DeleteWorkGroup"}
