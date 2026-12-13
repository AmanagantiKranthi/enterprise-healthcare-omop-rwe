"""Security and cost review of the project's AWS resources (Week 7 Task 5, ADR-008).

Commands (repository root, the deployer's AWS CLI profile):
    .\\.venv\\Scripts\\python.exe scripts\\aws_review.py iam
        every policy the project wrote (the deployer group's inline policy; the inline and trust policies of the roles
        under /omop-lakehouse/; the policies of the project's buckets, KMS keys and alert topic) checked with IAM Access
        Analyzer ValidatePolicy (grammar, security warnings, suggestions); each role's actions and resources and its
        last use. Writes docs/evidence/aws/iam_review.md
    .\\.venv\\Scripts\\python.exe scripts\\aws_review.py cost [--start 2026-12-01]
        cost per service and record type (usage, credits, tax) from Cost Explorer (GetCostAndUsage, USD 0.01 per
        request) for the month so far. Writes docs/evidence/aws/cost.md

Read-only. The account ID is replaced by <account-id> in the evidence.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from aws_glue import PREFIX, REGION, aws, bucket, now  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parents[1]
EVIDENCE = REPO_ROOT / "docs" / "evidence" / "aws"
GROUP = "omop-lakehouse-deployers"
GROUP_POLICY = "omop-lakehouse-iam"
ROLE_PATH = "/omop-lakehouse/"
BUCKETS = ("bronze", "silver", "cdm", "artifacts", "tfstate", "audit")
KEYS = ("data", "audit")
ORDER = {"ERROR": 0, "SECURITY_WARNING": 1, "WARNING": 2, "SUGGESTION": 3}


# ---------------------------------------------------------------- pure helpers (unit-tested)

def redact(text: str, account: str) -> str:
    return text.replace(account, "<account-id>")


def cell(text: str) -> str:
    """Text that stays inside one Markdown table cell."""
    return " ".join(text.split()).replace("|", "/")


def as_list(value: object) -> list:
    return value if isinstance(value, list) else [value]


def statements(document: dict) -> list[tuple[str, str, str]]:
    """(sid, actions, resources) of each statement of a policy document, for the review table."""
    rows = []
    for st in as_list(document.get("Statement", [])):
        actions = ", ".join(as_list(st.get("Action", st.get("NotAction", []))))
        resources = ", ".join(as_list(st.get("Resource", st.get("NotResource", []))))
        rows.append((st.get("Sid", "-"), f"{st.get('Effect', '')}: {actions}", resources))
    return rows


def summarize(findings: list[dict]) -> str:
    if not findings:
        return "none"
    counts: dict[str, int] = {}
    for f in findings:
        counts[f["findingType"]] = counts.get(f["findingType"], 0) + 1
    return ", ".join(f"{n} {t}" for t, n in sorted(counts.items(), key=lambda kv: ORDER.get(kv[0], 9)))


def month_period(start: str | None, today: date) -> tuple[str, str]:
    """Cost Explorer period: the first of the month (or start) to tomorrow (the end date is exclusive)."""
    first = date.fromisoformat(start) if start else today.replace(day=1)
    return first.isoformat(), (today + timedelta(days=1)).isoformat()


def cost_table(results_by_time: list[dict]) -> dict[str, dict[str, float]]:
    """service -> record type (Usage, Credit, Tax, ...) -> USD, summed over the periods."""
    table: dict[str, dict[str, float]] = {}
    for period in results_by_time:
        for group in period["Groups"]:
            service, record_type = group["Keys"]
            row = table.setdefault(service, {})
            row[record_type] = row.get(record_type, 0.0) + float(group["Metrics"]["UnblendedCost"]["Amount"])
    return table


# ---------------------------------------------------------------- commands

def cmd_iam(args: argparse.Namespace) -> int:
    session, account = aws()
    iam, analyzer = session.client("iam"), session.client("accessanalyzer")
    s3, kms, sns = session.client("s3"), session.client("kms"), session.client("sns")
    checked: list[tuple[str, str, list[dict]]] = []

    def validate(name: str, document: dict | str, policy_type: str, resource_type: str | None = None) -> None:
        text = document if isinstance(document, str) else json.dumps(document)
        extra = {"validatePolicyResourceType": resource_type} if resource_type else {}
        findings = []
        for page in analyzer.get_paginator("validate_policy").paginate(policyDocument=text, policyType=policy_type,
                                                                       **extra):
            findings += page["findings"]
        checked.append((name, policy_type.lower().replace("_", " "), findings))

    validate(f"group {GROUP}: inline {GROUP_POLICY}",
             iam.get_group_policy(GroupName=GROUP, PolicyName=GROUP_POLICY)["PolicyDocument"], "IDENTITY_POLICY")
    group_managed = [p["PolicyName"] for p in iam.list_attached_group_policies(GroupName=GROUP)["AttachedPolicies"]]

    roles = [r for page in iam.get_paginator("list_roles").paginate(PathPrefix=ROLE_PATH) for r in page["Roles"]]
    role_rows, role_use = [], []
    for role in sorted(roles, key=lambda r: r["RoleName"]):
        name = role["RoleName"]
        validate(f"role {name}: trust", role["AssumeRolePolicyDocument"], "RESOURCE_POLICY",
                 "AWS::IAM::AssumeRolePolicyDocument")
        for policy_name in iam.list_role_policies(RoleName=name)["PolicyNames"]:
            document = iam.get_role_policy(RoleName=name, PolicyName=policy_name)["PolicyDocument"]
            validate(f"role {name}: inline {policy_name}", document, "IDENTITY_POLICY")
            role_rows += [(name, *row) for row in statements(document)]
        attached = iam.list_attached_role_policies(RoleName=name)["AttachedPolicies"]
        last = iam.get_role(RoleName=name)["Role"].get("RoleLastUsed", {})
        used = last.get("LastUsedDate")
        role_use.append((name, ", ".join(p["PolicyName"] for p in attached) or "none",
                         f"{used.astimezone(UTC):%Y-%m-%d} ({last.get('Region', '-')})" if used else "never"))

    for part in BUCKETS:
        name = bucket(account, part)
        validate(f"bucket {PREFIX}-{part}", s3.get_bucket_policy(Bucket=name)["Policy"], "RESOURCE_POLICY",
                 "AWS::S3::Bucket")
    for key in KEYS:
        key_id = kms.describe_key(KeyId=f"alias/{PREFIX}-{key}")["KeyMetadata"]["KeyId"]
        validate(f"KMS key {PREFIX}-{key}", kms.get_key_policy(KeyId=key_id, PolicyName="default")["Policy"],
                 "RESOURCE_POLICY")
    topic = f"arn:aws:sns:{REGION}:{account}:{PREFIX}-alerts"
    validate(f"SNS topic {PREFIX}-alerts", sns.get_topic_attributes(TopicArn=topic)["Attributes"]["Policy"],
             "RESOURCE_POLICY")

    blocking = [(n, f) for n, _, fs in checked for f in fs if f["findingType"] in ("ERROR", "SECURITY_WARNING")]
    for name, kind, findings in checked:
        print(f"{'FAIL' if any(f['findingType'] in ('ERROR', 'SECURITY_WARNING') for f in findings) else 'PASS'}  "
              f"{name} ({kind}): {summarize(findings)}")
    md = ["# IAM and resource policy review", "",
          f"Generated by `scripts/aws_review.py iam` at {now()} (UTC). Every policy the project wrote, checked "
          "with IAM Access Analyzer `ValidatePolicy`; errors and security warnings fail the review, warnings and "
          "suggestions are listed for a decision. The account ID is shown as `<account-id>`.", "",
          f"Result: **{'FAIL' if blocking else 'PASS'}** ({len(checked)} policies, "
          f"{sum(len(fs) for _, _, fs in checked)} findings, {len(blocking)} errors or security warnings).", "",
          "| Policy | Type | Findings |", "| --- | --- | --- |"]
    md += [f"| {n} | {k} | {summarize(fs)} |" for n, k, fs in checked]
    details = [(n, f) for n, _, fs in checked for f in fs]
    if details:
        md += ["", "| Policy | Finding | Issue | Detail |", "| --- | --- | --- | --- |"]
        md += [f"| {n} | {f['findingType']} | `{f['issueCode']}` | {cell(redact(f['findingDetails'], account))} |"
               for n, f in sorted(details, key=lambda d: ORDER.get(d[1]["findingType"], 9))]
    md += ["", f"Deployer group `{GROUP}`: managed policies {', '.join(group_managed) or 'none'} and the inline policy "
           f"`{GROUP_POLICY}` (IAM limited to the path `{ROLE_PATH}`). `PowerUserAccess` is broad: accepted for a "
           "one-person demo account (ADR-008 AW-2); production would use per-pipeline roles assumed through IAM "
           "Identity Center.", "",
           "Service roles (inline policies only; no managed policies expected):", "",
           "| Role | Managed policies | Last used |", "| --- | --- | --- |"]
    md += [f"| {n} | {m} | {u} |" for n, m, u in role_use]
    md += ["", "What each role may do:", "", "| Role | Statement | Effect: actions | Resources |",
           "| --- | --- | --- | --- |"]
    md += [f"| {n} | {sid} | {redact(a, account)} | {redact(r, account)} |" for n, sid, a, r in role_rows]
    path = EVIDENCE / "iam_review.md"
    path.write_text("\n".join(md) + "\n", encoding="utf-8", newline="\n")
    print(f"evidence: {path.relative_to(REPO_ROOT).as_posix()}")
    return 1 if blocking else 0


def cmd_cost(args: argparse.Namespace) -> int:
    session, _ = aws()
    ce = session.client("ce", region_name="us-east-1")  # Cost Explorer's endpoint
    start, end = month_period(args.start, datetime.now(UTC).date())
    result = ce.get_cost_and_usage(TimePeriod={"Start": start, "End": end}, Granularity="MONTHLY",
                                   Metrics=["UnblendedCost"],
                                   GroupBy=[{"Type": "DIMENSION", "Key": "SERVICE"},
                                            {"Type": "DIMENSION", "Key": "RECORD_TYPE"}])
    table = cost_table(result["ResultsByTime"])
    kinds = sorted({k for row in table.values() for k in row}, key=lambda k: (k != "Usage", k))
    md = ["# AWS cost, month to date", "",
          f"Generated by `scripts/aws_review.py cost` at {now()} (UTC) from Cost Explorer (`GetCostAndUsage`, "
          f"unblended cost by service and record type, {start} to {end} exclusive). Whole account: it also holds a "
          "few resources of other work, which this project does not manage. Cost Explorer data can be up to a day "
          "behind. A negative Credit is an AWS credit or free trial applied to the charge.", "",
          f"| Service | {' | '.join(kinds)} | Net USD |", "| --- |" + " ---: |" * (len(kinds) + 1)]
    for service, row in sorted(table.items(), key=lambda kv: -sum(v for v in kv[1].values() if v > 0)):
        if max(abs(v) for v in row.values()) < 0.005:
            continue
        net = sum(row.values())
        md.append(f"| {service} | {' | '.join(f'{row.get(k, 0.0):.2f}' for k in kinds)} | {net:.2f} |")
        print(f"{service:<45} " + "  ".join(f"{k} {row.get(k, 0.0):7.2f}" for k in kinds) + f"  net {net:7.2f}")
    totals = {k: sum(row.get(k, 0.0) for row in table.values()) for k in kinds}
    net_total = sum(totals.values())
    md.append(f"| **total** | {' | '.join(f'{totals[k]:.2f}' for k in kinds)} | **{net_total:.2f}** |")
    print(f"{'total':<45} " + "  ".join(f"{k} {totals[k]:7.2f}" for k in kinds) + f"  net {net_total:7.2f}")
    path = EVIDENCE / "cost.md"
    path.write_text("\n".join(md) + "\n", encoding="utf-8", newline="\n")
    print(f"evidence: {path.relative_to(REPO_ROOT).as_posix()}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("iam")
    sub.add_parser("cost").add_argument("--start", help="first day, YYYY-MM-DD (default: the first of this month)")
    args = parser.parse_args(argv)
    return {"iam": cmd_iam, "cost": cmd_cost}[args.command](args)


if __name__ == "__main__":
    sys.exit(main())
