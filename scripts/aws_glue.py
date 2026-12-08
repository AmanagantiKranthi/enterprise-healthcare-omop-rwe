"""Run the pipeline on AWS Glue (ADR-008 AW-12): deploy the code, upload the data, run a step, check it.

Commands (repository root, the deployer's AWS CLI profile):
    .\\.venv\\Scripts\\python.exe scripts\\aws_glue.py deploy
        zip src/omop_lakehouse, config/ and the rendered CDM DDL (committed code only) and upload it with
        glue_jobs/run_step.py to the artifacts bucket
    .\\.venv\\Scripts\\python.exe scripts\\aws_glue.py upload --source mimic_iv_demo
        landing files, Bronze batches + ledger and the vocabulary snapshot; S3 checks each file's SHA-256
    .\\.venv\\Scripts\\python.exe scripts\\aws_glue.py keymaps --schema cdm_synpuf
        the local persistent key maps (ADR-007 CK-1) as the published maps on S3, so a Glue build keeps the IDs
    .\\.venv\\Scripts\\python.exe scripts\\aws_glue.py run --step silver --source mimic_iv_demo [--workers 2]
            [--shuffle-partitions 144] [--timeout 120]
        start the Glue job and wait; copy its evidence to docs/evidence/aws/, compare the fingerprints with the
        local evidence and add the run (time, DPU-seconds, cost) to docs/evidence/aws/glue_runs.md

Bucket names are the project prefix plus the caller's account ID (STS); nothing account-specific is committed.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import io
import json
import re
import subprocess
import sys
import time
import zipfile
from datetime import UTC, datetime
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
REGION = "ap-south-1"
PREFIX = "omop-lakehouse-dev"
JOB = f"{PREFIX}-step"
FLEX_USD_PER_DPU_HOUR = 0.29  # Glue 5.x Flex, ap-south-1 (docs/evidence/aws_prices_ap_south_1.md)
BUNDLE_PARTS = ("src/omop_lakehouse", "config", "sql/ddl/postgresql/rendered")
EVIDENCE = {"silver": "silver_{source}.md", "omop": "omop_cdm_mimic.md", "omop_claims": "omop_cdm_synpuf.md"}
TERMINAL = {"SUCCEEDED", "FAILED", "STOPPED", "TIMEOUT", "ERROR", "EXPIRED"}
FINGERPRINT_ROW = re.compile(r"^\|\s*(\w+)\s*\|.*`([0-9a-f]{16})`")


# ---------------------------------------------------------------- pure helpers (unit-tested)

def bundle_files(root: Path) -> list[Path]:
    """Files that go into the Glue bundle: the package, the configuration and the rendered DDL."""
    files = [p for part in BUNDLE_PARTS for p in sorted((root / part).rglob("*"))
             if p.is_file() and "__pycache__" not in p.parts and p.suffix != ".pyc"]
    return [*files, root / "pyproject.toml"]


def zip_bytes(root: Path, files: list[Path]) -> bytes:
    """A reproducible zip: sorted entries and a fixed timestamp, so the same files give the same bytes."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for path in sorted(files):
            info = zipfile.ZipInfo(path.relative_to(root).as_posix(), date_time=(2026, 1, 1, 0, 0, 0))
            info.compress_type = zipfile.ZIP_DEFLATED
            archive.writestr(info, path.read_bytes())
    return buffer.getvalue()


def upload_plan(root: Path, source: str) -> list[tuple[Path, str, str]]:
    """(local file, bucket part, key) for a source's landing files, Bronze batches and ledger."""
    plan = []
    landing = root / "data" / "landing" / source
    for path in sorted(landing.rglob("*")):
        if path.is_file() and "_unzipped" not in path.relative_to(landing).parts:
            plan.append((path, "bronze", f"landing/{source}/{path.relative_to(landing).as_posix()}"))
    for name in (f"{source}.json", f"{source}.rowcounts.json"):
        path = root / "data" / "landing" / "_manifests" / name
        if path.is_file():
            plan.append((path, "bronze", f"landing/_manifests/{name}"))
    bronze = root / "data" / "bronze" / source
    for path in sorted(bronze.rglob("*")):
        rel = path.relative_to(bronze)
        if path.is_file() and path.suffix != ".crc" and "_extract" not in rel.parts:
            plan.append((path, "bronze", f"{source}/{rel.as_posix()}"))
    return plan


def vocab_plan(root: Path) -> tuple[str, list[tuple[Path, str, str]], list[str]]:
    """The vocabulary snapshot as published lake tables: (snapshot run id, files, table names)."""
    vocab = root / "data" / "silver" / "vocab"
    run_id = json.loads((vocab / "_snapshot.json").read_text(encoding="utf-8"))["run_id"]
    tables = sorted(p.name for p in vocab.iterdir() if p.is_dir() and not p.name.startswith(("_", ".")))
    plan = [(path, "silver", f"vocab/{t}/run={run_id}/{path.relative_to(vocab / t).as_posix()}")
            for t in tables for path in sorted((vocab / t).rglob("*")) if path.is_file() and path.suffix != ".crc"]
    plan.append((vocab / "_snapshot.json", "silver", "vocab/_snapshot.json"))
    return run_id, plan, tables


def keymap_plan(root: Path, schema: str) -> tuple[str, list[tuple[Path, str, str]], list[str]]:
    """The local key maps of a CDM schema as published lake tables under one run label derived from their content
    (the same maps give the same label, so a second upload changes nothing)."""
    maps_dir = root / "data" / "omop" / schema / "_keymaps"
    names = sorted(p.name for p in maps_dir.iterdir() if p.is_dir() and not p.name.startswith((".", "_")))
    files = [(n, p) for n in names for p in sorted((maps_dir / n).rglob("*")) if p.is_file() and p.suffix != ".crc"]
    digest = hashlib.sha256()
    for name, path in files:
        digest.update(f"{name}/{path.relative_to(maps_dir / name).as_posix()}".encode() + b"\0" + path.read_bytes())
    label = f"local-{digest.hexdigest()[:12]}"
    plan = [(path, "cdm", f"{schema}/_keymaps/{name}/run={label}/{path.relative_to(maps_dir / name).as_posix()}")
            for name, path in files]
    return label, plan, names


def fingerprints(text: str) -> dict[str, str]:
    """table -> fingerprint from an evidence file's tables (rows ending in a backticked 16-hex value)."""
    found = {}
    for line in text.splitlines():
        match = FINGERPRINT_ROW.match(line)
        if match and match.group(1) not in ("Code", "Config"):
            found[match.group(1)] = match.group(2)
    return found


def compare(local: dict[str, str], aws: dict[str, str]) -> tuple[int, int, list[str]]:
    keys = sorted(set(local) | set(aws))
    differ = [k for k in keys if local.get(k) != aws.get(k)]
    return len(keys) - len(differ), len(keys), differ


def sha256_b64(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return base64.b64encode(digest.digest()).decode()


# ---------------------------------------------------------------- AWS

def aws():
    import boto3
    session = boto3.session.Session(region_name=REGION)
    account = session.client("sts").get_caller_identity()["Account"]
    return session, account


def bucket(account: str, part: str) -> str:
    return f"{PREFIX}-{part}-{account}"


def put_checked(s3, bucket_name: str, key: str, path: Path) -> bool:
    """Upload unless S3 already holds the same SHA-256; S3 rejects the upload if the bytes do not match it."""
    from botocore.exceptions import ClientError

    checksum = sha256_b64(path)
    try:
        head = s3.head_object(Bucket=bucket_name, Key=key, ChecksumMode="ENABLED")
        if head.get("ChecksumSHA256") == checksum:
            return False
    except ClientError as exc:
        if exc.response["Error"]["Code"] not in ("404", "NoSuchKey", "NotFound"):
            raise
    with path.open("rb") as handle:
        s3.put_object(Bucket=bucket_name, Key=key, Body=handle, ChecksumSHA256=checksum)
    return True


def git(*args: str) -> str:
    result = subprocess.run(["git", *args], cwd=REPO_ROOT, check=True,  # noqa: S603, S607 - git from PATH, fixed args
                            capture_output=True, text=True)
    return result.stdout.strip()


def cmd_deploy(args: argparse.Namespace) -> int:
    dirty = git("status", "--porcelain", "--", *BUNDLE_PARTS, "glue_jobs", "pyproject.toml")
    if dirty and not args.allow_dirty:
        print(f"uncommitted changes in the bundled code; commit first (or --allow-dirty):\n{dirty}")
        return 1
    commit = git("rev-parse", "HEAD")
    data = zip_bytes(REPO_ROOT, bundle_files(REPO_ROOT))
    name = f"omop_bundle-{hashlib.sha256(data).hexdigest()[:12]}.zip"
    out = REPO_ROOT / "build" / "glue"
    out.mkdir(parents=True, exist_ok=True)
    (out / name).write_bytes(data)
    session, account = aws()
    s3 = session.client("s3")
    target = bucket(account, "artifacts")
    put_checked(s3, target, f"code/{name}", out / name)
    put_checked(s3, target, "code/run_step.py", REPO_ROOT / "glue_jobs" / "run_step.py")
    info = {"bundle": f"s3://{target}/code/{name}", "git_commit": commit, "deployed_at": now()}
    (out / "last_deploy.json").write_text(json.dumps(info, indent=2) + "\n", encoding="utf-8")
    print(f"bundle {name} ({len(data):,} bytes, {len(bundle_files(REPO_ROOT))} files) from {commit[:12]} "
          f"-> s3://{target}/code/")
    return 0


def cmd_upload(args: argparse.Namespace) -> int:
    session, account = aws()
    s3 = session.client("s3")
    groups: dict[str, list[int]] = {}

    def send(plan: list[tuple[Path, str, str]], group: str) -> None:
        stats = groups.setdefault(group, [0, 0, 0])
        for path, part, key in plan:
            stats[0] += 1
            stats[1] += path.stat().st_size
            stats[2] += put_checked(s3, bucket(account, part), key, path)

    plan = upload_plan(REPO_ROOT, args.source)
    send([p for p in plan if p[2].startswith("landing/")], "landing files and download manifests")
    send([p for p in plan if not p[2].startswith("landing/")], "Bronze batches and ledger")
    run_id, vplan, tables = vocab_plan(REPO_ROOT)
    send(vplan, f"vocabulary snapshot {run_id}")
    for table in tables:  # published last, after every file is in place
        pointer = {"run_id": run_id, "previous_run_id": None, "published_at": now()}
        s3.put_object(Bucket=bucket(account, "silver"), Key=f"vocab/{table}/_current.json",
                      Body=(json.dumps(pointer) + "\n").encode())
    lines = [f"# Upload to S3: `{args.source}`", "",
             f"Generated by `scripts/aws_glue.py upload` at {now()} (UTC). Every file is sent with its SHA-256; S3 "
             "verifies it on arrival and a file already stored with the same SHA-256 is skipped.", "",
             "| Group | Files | Bytes | Uploaded | Already there |", "| --- | ---: | ---: | ---: | ---: |"]
    for group, (files, size, sent) in groups.items():
        lines.append(f"| {group} | {files:,} | {size:,} | {sent:,} | {files - sent:,} |")
        print(f"{group:<45} files {files:>5,}  bytes {size:>13,}  uploaded {sent:>5,}")
    lines += ["", f"Vocabulary tables published (pointer `_current.json`): {', '.join(tables)}."]
    path = REPO_ROOT / "docs" / "evidence" / "aws" / f"upload_{args.source}.md"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    print(f"evidence: {path.relative_to(REPO_ROOT).as_posix()}")
    return 0


def cmd_keymaps(args: argparse.Namespace) -> int:
    session, account = aws()
    s3 = session.client("s3")
    label, plan, names = keymap_plan(REPO_ROOT, args.schema)
    sent = sum(put_checked(s3, bucket(account, part), key, path) for path, part, key in plan)
    for name in names:  # published after every file is in place; the next build extends these maps
        key = f"{args.schema}/_keymaps/{name}/_current.json"
        try:
            before = json.loads(s3.get_object(Bucket=bucket(account, "cdm"), Key=key)["Body"].read())["run_id"]
        except s3.exceptions.NoSuchKey:
            before = None
        pointer = {"run_id": label, "previous_run_id": before if before != label else None, "published_at": now()}
        s3.put_object(Bucket=bucket(account, "cdm"), Key=key, Body=(json.dumps(pointer) + "\n").encode())
    size = sum(path.stat().st_size for path, _, _ in plan)
    print(f"key maps {', '.join(names)}: {len(plan)} files, {size:,} bytes, uploaded {sent}, published as run={label}")
    return 0


def cmd_run(args: argparse.Namespace) -> int:
    deploy = json.loads((REPO_ROOT / "build" / "glue" / "last_deploy.json").read_text(encoding="utf-8"))
    session, account = aws()
    glue, s3 = session.client("glue"), session.client("s3")
    arguments = {"--step": args.step, "--source": args.source, "--bundle": deploy["bundle"],
                 "--git_commit": deploy["git_commit"]}
    if args.shuffle_partitions:
        arguments["--shuffle_partitions"] = str(args.shuffle_partitions)
    overrides = {"Timeout": args.timeout} if args.timeout else {}
    for attempt in range(1, 16):
        try:
            run_id = glue.start_job_run(JobName=JOB, WorkerType="G.1X", NumberOfWorkers=args.workers,
                                        Arguments=arguments, **overrides)["JobRunId"]
            break
        except glue.exceptions.ConcurrentRunsExceededException:
            # The job allows one run at a time, and Glue frees the slot a little after the previous run ends.
            if attempt == 15:
                raise
            print("the previous run still holds the job's only slot; retrying in 20 s")
            time.sleep(20)
    print(f"started {JOB} run {run_id} ({args.step} {args.source}, {args.workers} x G.1X, Flex)")
    state = None
    while state not in TERMINAL:
        time.sleep(30)
        job_run = glue.get_job_run(JobName=JOB, RunId=run_id)["JobRun"]
        if job_run["JobRunState"] != state:
            state = job_run["JobRunState"]
            print(f"{now()}  {state}")
    seconds, dpu_seconds = job_run.get("ExecutionTime", 0), job_run.get("DPUSeconds", 0)
    usd = dpu_seconds / 3600 * FLEX_USD_PER_DPU_HOUR

    out = REPO_ROOT / "docs" / "evidence" / "aws"
    logs = REPO_ROOT / "logs" / "glue_runs" / run_id
    prefix = f"runs/{run_id}/"
    for obj in s3.list_objects_v2(Bucket=bucket(account, "artifacts"), Prefix=prefix).get("Contents", []):
        rel = obj["Key"][len(prefix):]
        target = out / rel.split("/", 1)[1] if rel.startswith("evidence/") else logs / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(s3.get_object(Bucket=bucket(account, "artifacts"), Key=obj["Key"])["Body"].read())
    name = EVIDENCE[args.step].format(source=args.source)
    check = "-"
    if (out / name).is_file() and (REPO_ROOT / "docs" / "evidence" / name).is_file():
        equal, total, differ = compare(fingerprints((REPO_ROOT / "docs" / "evidence" / name).read_text("utf-8")),
                                       fingerprints((out / name).read_text("utf-8")))
        check = f"{equal}/{total} equal" + (f" (differ: {', '.join(differ)})" if differ else "")
    print(f"{state}: {seconds} s, {dpu_seconds} DPU-seconds, ~USD {usd:.3f}; fingerprints vs local: {check}")
    if state != "SUCCEEDED":
        print(f"error: {job_run.get('ErrorMessage', '-')}")
    runs = out / "glue_runs.md"
    if not runs.is_file():
        runs.write_text("# Glue job runs\n\nAppended by `scripts/aws_glue.py run`. Cost = DPU-seconds x USD "
                        f"{FLEX_USD_PER_DPU_HOUR} per DPU-hour (Glue 5.x Flex, `ap-south-1`).\n\n"
                        "| Started (UTC) | Step | Source | Workers | State | Seconds | DPU-seconds | USD | "
                        "Fingerprints vs local | Commit |\n"
                        "| --- | --- | --- | ---: | --- | ---: | ---: | ---: | --- | --- |\n",
                        encoding="utf-8", newline="\n")
    with runs.open("a", encoding="utf-8", newline="\n") as handle:
        handle.write(f"| {job_run['StartedOn'].astimezone(UTC):%Y-%m-%d %H:%M} | {args.step} | {args.source} | "
                     f"{args.workers} | {state} | {seconds} | {dpu_seconds} | {usd:.3f} | {check} | "
                     f"`{deploy['git_commit'][:12]}` |\n")
    return 0 if state == "SUCCEEDED" else 1


def now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    deploy = sub.add_parser("deploy")
    deploy.add_argument("--allow-dirty", action="store_true")
    upload = sub.add_parser("upload")
    upload.add_argument("--source", required=True)
    keymaps = sub.add_parser("keymaps")
    keymaps.add_argument("--schema", required=True)
    run = sub.add_parser("run")
    run.add_argument("--step", required=True, choices=sorted(EVIDENCE))
    run.add_argument("--source", required=True)
    run.add_argument("--workers", type=int, default=2)
    run.add_argument("--shuffle-partitions", type=int, help="Spark shuffle partitions (default: the code's 8)")
    run.add_argument("--timeout", type=int, help="minutes (default: the job's 60)")
    args = parser.parse_args(argv)
    return {"deploy": cmd_deploy, "upload": cmd_upload, "keymaps": cmd_keymaps, "run": cmd_run}[args.command](args)


if __name__ == "__main__":
    sys.exit(main())
