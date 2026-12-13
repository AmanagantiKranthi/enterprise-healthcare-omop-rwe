"""Check the project's alerts on AWS (Week 7 Task 5, ADR-008): the root-usage alarm, the Glue failure rule and the
Redshift compute alarm, all publishing to the SNS topic `omop-lakehouse-dev-alerts` (infra/terraform/envs/dev/
monitoring.tf).

Usage (repository root, the deployer's AWS CLI profile):
    .\\.venv\\Scripts\\python.exe scripts\\aws_monitoring_check.py
        read-only checks: e-mail subscriptions confirmed; the trail delivers to CloudWatch Logs; the deployed metric
        filter matches a root sign-in and nothing else of the sample events (CloudWatch Logs TestMetricFilter); the
        deployed EventBridge pattern matches FAILED and TIMEOUT runs of the project's job only (TestEventPattern);
        both alarms exist and notify the topic
    .\\.venv\\Scripts\\python.exe scripts\\aws_monitoring_check.py --send-test
        also sets the Redshift alarm to ALARM once (SetAlarmState), which e-mails the subscribers; the alarm returns
        to OK at its next evaluation
    .\\.venv\\Scripts\\python.exe scripts\\aws_monitoring_check.py --live 2
        after a real root sign-in: the root events the deployed filter finds in the trail's log group in the last 2
        hours (time, event name and region only), the RootAccountUsage data points and the alarm's state changes;
        prints only, writes no evidence

The checks use made-up sample events; only --live reads the account's events, and it prints no CloudTrail record.
Evidence: docs/evidence/aws/monitoring.md (no e-mail addresses, no account ID).
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from aws_glue import JOB, PREFIX, REGION, aws, now  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parents[1]
TOPIC = f"{PREFIX}-alerts"
TRAIL = f"{PREFIX}-trail"
LOG_GROUP = f"/aws/cloudtrail/{TRAIL}"
ROOT_ALARM = f"{PREFIX}-root-usage"
REDSHIFT_ALARM = f"{PREFIX}-redshift-compute"
GLUE_RULE = f"{PREFIX}-glue-failed"
SAMPLE_ACCOUNT = "123456789012"


def cloudtrail_samples() -> list[tuple[str, dict, bool]]:
    """(label, CloudTrail record, should the root filter match it)."""
    root = {"type": "Root", "principalId": SAMPLE_ACCOUNT, "arn": f"arn:aws:iam::{SAMPLE_ACCOUNT}:root",
            "accountId": SAMPLE_ACCOUNT}
    return [
        ("root console sign-in", {"eventVersion": "1.08", "userIdentity": root, "eventSource": "signin.amazonaws.com",
                                  "eventName": "ConsoleLogin", "eventType": "AwsConsoleSignIn"}, True),
        ("root API call", {"eventVersion": "1.08", "userIdentity": root, "eventSource": "s3.amazonaws.com",
                           "eventName": "ListBuckets", "eventType": "AwsApiCall"}, True),
        ("call by a service on the root's behalf", {"eventVersion": "1.08",
                                                    "userIdentity": dict(root, invokedBy="support.amazonaws.com"),
                                                    "eventSource": "support.amazonaws.com",
                                                    "eventName": "DescribeCases", "eventType": "AwsApiCall"}, False),
        ("AWS service event", {"eventVersion": "1.08", "userIdentity": root, "eventSource": "kms.amazonaws.com",
                               "eventName": "RotateKey", "eventType": "AwsServiceEvent"}, False),
        ("IAM user (deployer) sign-in", {"eventVersion": "1.08",
                                         "userIdentity": {"type": "IAMUser", "userName": "student01",
                                                          "accountId": SAMPLE_ACCOUNT},
                                         "eventSource": "signin.amazonaws.com", "eventName": "ConsoleLogin",
                                         "eventType": "AwsConsoleSignIn"}, False),
    ]


def glue_samples(account: str) -> list[tuple[str, dict, bool]]:
    """(label, EventBridge event, should the Glue failure rule match it)."""
    def event(job: str, state: str) -> dict:
        return {"version": "0", "id": "00000000-0000-0000-0000-000000000000", "detail-type": "Glue Job State Change",
                "source": "aws.glue", "account": account, "time": "2026-12-08T10:00:00Z", "region": REGION,
                "resources": [], "detail": {"jobName": job, "severity": "ERROR", "state": state,
                                            "jobRunId": "jr_sample", "message": "sample event"}}
    return [("FAILED run of the project's job", event(JOB, "FAILED"), True),
            ("TIMEOUT run of the project's job", event(JOB, "TIMEOUT"), True),
            ("SUCCEEDED run of the project's job", event(JOB, "SUCCEEDED"), False),
            ("FAILED run of another job", event("another-job", "FAILED"), False)]


def live(session, hours: float) -> int:
    """What happened to real root activity: log events matched by the deployed filter, metric data points, alarm
    state changes. Prints only; the CloudTrail records are not printed (they hold IP addresses)."""
    logs, cloudwatch = session.client("logs"), session.client("cloudwatch")
    end = datetime.now(UTC)
    start = end - timedelta(hours=hours)
    pattern = logs.describe_metric_filters(logGroupName=LOG_GROUP, filterNamePrefix=ROOT_ALARM)["metricFilters"][0][
        "filterPattern"]
    events = []
    for page in logs.get_paginator("filter_log_events").paginate(logGroupName=LOG_GROUP, filterPattern=pattern,
                                                                startTime=int(start.timestamp() * 1000)):
        for event in page["events"]:
            record = json.loads(event["message"])
            events.append((record.get("eventTime"), record.get("eventName"), record.get("awsRegion")))
    print(f"root events in {LOG_GROUP} since {start:%Y-%m-%d %H:%M} UTC: {len(events)}")
    for when, name, region in sorted(events):
        print(f"  {when}  {name}  {region}")
    points = cloudwatch.get_metric_statistics(Namespace="OmopLakehouse/Security", MetricName="RootAccountUsage",
                                              StartTime=start, EndTime=end, Period=300, Statistics=["Sum"])
    print(f"RootAccountUsage data points: {len(points['Datapoints'])}")
    for point in sorted(points["Datapoints"], key=lambda p: p["Timestamp"]):
        print(f"  {point['Timestamp'].astimezone(UTC):%Y-%m-%d %H:%M} UTC  sum {point['Sum']:.0f}")
    history = cloudwatch.describe_alarm_history(AlarmName=ROOT_ALARM, HistoryItemType="StateUpdate",
                                                StartDate=start, EndDate=end)["AlarmHistoryItems"]
    print(f"{ROOT_ALARM} state changes: {len(history)}")
    for item in sorted(history, key=lambda h: h["Timestamp"]):
        print(f"  {item['Timestamp'].astimezone(UTC):%Y-%m-%d %H:%M} UTC  {item['HistorySummary']}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--send-test", action="store_true", help="set the Redshift alarm to ALARM once (e-mails)")
    parser.add_argument("--live", type=float, metavar="HOURS", help="show the root-alarm path for the last HOURS")
    args = parser.parse_args(argv)
    session, account = aws()
    if args.live:
        return live(session, args.live)
    sns, trail = session.client("sns"), session.client("cloudtrail")
    logs, events, cloudwatch = session.client("logs"), session.client("events"), session.client("cloudwatch")
    topic_arn = f"arn:aws:sns:{REGION}:{account}:{TOPIC}"
    results: list[tuple[str, bool, str]] = []

    subs = sns.list_subscriptions_by_topic(TopicArn=topic_arn)["Subscriptions"]
    confirmed = sum(1 for s in subs if s["SubscriptionArn"].startswith("arn:"))
    results.append(("E-mail subscriptions confirmed", confirmed == len(subs) > 0, f"{confirmed} of {len(subs)}"))

    described = trail.describe_trails(trailNameList=[TRAIL])["trailList"][0]
    status = trail.get_trail_status(Name=TRAIL)
    delivered = status.get("LatestCloudWatchLogsDeliveryTime")
    error = status.get("LatestCloudWatchLogsDeliveryError")
    results.append(("Trail logging and sending to CloudWatch Logs",
                    status["IsLogging"] and LOG_GROUP in described.get("CloudWatchLogsLogGroupArn", "")
                    and delivered is not None and not error,
                    f"last delivery {delivered.astimezone(UTC):%Y-%m-%d %H:%M} UTC" if delivered
                    else f"no delivery yet {error or ''}"))

    filters = logs.describe_metric_filters(logGroupName=LOG_GROUP, filterNamePrefix=ROOT_ALARM)["metricFilters"]
    samples = cloudtrail_samples()
    if filters:
        matches = logs.test_metric_filter(filterPattern=filters[0]["filterPattern"],
                                          logEventMessages=[json.dumps(e) for _, e, _ in samples])["matches"]
        matched = {m["eventNumber"] for m in matches}
        for number, (label, _, expected) in enumerate(samples, start=1):
            results.append((f"Root filter, sample: {label}", (number in matched) == expected,
                            "matches" if number in matched else "no match"))
    else:
        results.append(("Root metric filter deployed", False, "not found"))

    pattern = events.describe_rule(Name=GLUE_RULE)["EventPattern"]
    for label, event, expected in glue_samples(account):
        hit = events.test_event_pattern(EventPattern=pattern, Event=json.dumps(event))["Result"]
        results.append((f"Glue rule, sample: {label}", hit == expected, "matches" if hit else "no match"))
    targets = events.list_targets_by_rule(Rule=GLUE_RULE)["Targets"]
    results.append(("Glue rule target is the alerts topic", [t["Arn"] for t in targets] == [topic_arn],
                    f"{len(targets)} target(s)"))

    alarms = {a["AlarmName"]: a for a in cloudwatch.describe_alarms(AlarmNames=[ROOT_ALARM, REDSHIFT_ALARM])
              ["MetricAlarms"]}
    for name in (ROOT_ALARM, REDSHIFT_ALARM):
        alarm = alarms.get(name)
        results.append((f"Alarm {name} notifies the topic", bool(alarm) and alarm["AlarmActions"] == [topic_arn],
                        f"state {alarm['StateValue']}" if alarm else "not found"))

    if args.send_test:
        cloudwatch.set_alarm_state(AlarmName=REDSHIFT_ALARM, StateValue="ALARM",
                                   StateReason="Test of the alert e-mail (scripts/aws_monitoring_check.py --send-test)")
        results.append(("Test notification sent (Redshift alarm set to ALARM)", True,
                        "check the inbox; the alarm returns to OK at its next evaluation"))

    for label, ok, detail in results:
        print(f"{'PASS' if ok else 'FAIL'}  {label}: {detail}")
    md = ["# Alerts on AWS", "",
          f"Generated by `scripts/aws_monitoring_check.py{' --send-test' if args.send_test else ''}` at {now()} (UTC). "
          "Sample events are made up; the deployed filter pattern and rule pattern are tested with CloudWatch Logs "
          "`TestMetricFilter` and EventBridge `TestEventPattern`.", "",
          "| Check | Result | Detail |", "| --- | --- | --- |"]
    md += [f"| {label} | {'PASS' if ok else 'FAIL'} | {detail} |" for label, ok, detail in results]
    path = REPO_ROOT / "docs" / "evidence" / "aws" / "monitoring.md"
    path.write_text("\n".join(md) + "\n", encoding="utf-8", newline="\n")
    print(f"evidence: {path.relative_to(REPO_ROOT).as_posix()}")
    return 0 if all(ok for _, ok, _ in results) else 1


if __name__ == "__main__":
    sys.exit(main())
