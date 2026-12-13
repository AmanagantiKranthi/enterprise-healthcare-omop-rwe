"""scripts/aws_review.py: the helpers behind the IAM and cost evidence (no AWS calls)."""

from __future__ import annotations

import importlib.util
import sys
from datetime import date

import pytest

from omop_lakehouse.common.paths import repo_root


@pytest.fixture(scope="module")
def review():
    spec = importlib.util.spec_from_file_location("aws_review", repo_root() / "scripts" / "aws_review.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules["aws_review"] = module
    spec.loader.exec_module(module)
    return module


def test_redact_and_cell(review):
    assert review.redact("arn:aws:iam::123456789012:role/x", "123456789012") == "arn:aws:iam::<account-id>:role/x"
    assert review.cell("a |\n b") == "a / b"


def test_statements_accept_strings_and_lists(review):
    document = {"Statement": [
        {"Sid": "Read", "Effect": "Allow", "Action": "s3:GetObject", "Resource": "arn:aws:s3:::b/*"},
        {"Effect": "Allow", "Action": ["kms:Decrypt", "kms:DescribeKey"], "Resource": ["k1", "k2"]},
    ]}
    assert review.statements(document) == [
        ("Read", "Allow: s3:GetObject", "arn:aws:s3:::b/*"),
        ("-", "Allow: kms:Decrypt, kms:DescribeKey", "k1, k2"),
    ]
    assert review.statements({"Statement": {"Effect": "Deny", "NotAction": "iam:*", "Resource": "*"}}) == [
        ("-", "Deny: iam:*", "*")]


def test_summarize_orders_by_severity(review):
    findings = [{"findingType": "SUGGESTION"}, {"findingType": "SECURITY_WARNING"}, {"findingType": "SUGGESTION"}]
    assert review.summarize(findings) == "1 SECURITY_WARNING, 2 SUGGESTION"
    assert review.summarize([]) == "none"


def test_month_period_ends_tomorrow(review):
    assert review.month_period(None, date(2026, 12, 13)) == ("2026-12-01", "2026-12-14")
    assert review.month_period("2026-12-05", date(2026, 12, 31)) == ("2026-12-05", "2027-01-01")


def test_cost_table_sums_by_service_and_record_type(review):
    def group(service, kind, usd):
        return {"Keys": [service, kind], "Metrics": {"UnblendedCost": {"Amount": str(usd)}}}
    periods = [{"Groups": [group("Amazon Redshift", "Usage", 0.34), group("Amazon Redshift", "Credit", -0.34),
                           group("AWS Glue", "Usage", 1.0)]},
               {"Groups": [group("AWS Glue", "Usage", 0.65)]}]
    assert review.cost_table(periods) == {"Amazon Redshift": {"Usage": 0.34, "Credit": -0.34},
                                          "AWS Glue": {"Usage": 1.65}}
