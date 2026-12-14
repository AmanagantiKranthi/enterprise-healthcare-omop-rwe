"""Where the lakehouse tables live: the repository's data/ folder, or S3 on AWS Glue (ADR-008 AW-12).

Locations are strings: a local folder path or an s3:// URI, so Spark reads and writes them the same way.

Local (default): a run writes data/<layer>/<source>/_staging/<run id>/<table>/ and publishes it with a folder
rename (common.publish), as before this module existed.

S3 (OMOP_LAKE=s3, set by the Glue jobs): one bucket per layer, named <OMOP_S3_PREFIX>-<bucket>-<OMOP_S3_SUFFIX>
(the suffix is the account ID, passed at run time so it stays out of the repository). S3 has no rename, so a run
writes <table>/run=<run id>/ and publishing writes one small object, <table>/_current.json, that names the run;
readers follow it. The run published before stays for rollback; older runs are deleted.
"""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime
from pathlib import Path

from omop_lakehouse.common import publish as local_publish
from omop_lakehouse.common.paths import layer_path, repo_root

POINTER = "_current.json"
# layer -> (bucket name part, key prefix inside the bucket)
S3_LAYERS = {"landing": ("bronze", "landing/"), "bronze": ("bronze", ""), "silver": ("silver", ""),
             "quarantine": ("silver", "quarantine/"), "omop": ("cdm", "")}

_client = None


def is_s3() -> bool:
    return os.environ.get("OMOP_LAKE", "local") == "s3"


def s3_client():
    global _client
    if _client is None:
        import boto3  # available on AWS Glue and in the host .venv; not needed for local runs
        _client = boto3.client("s3")
    return _client


def set_s3_client(client) -> None:
    """Tests inject a fake client."""
    global _client
    _client = client


def bucket(name: str) -> str:
    return f"{os.environ['OMOP_S3_PREFIX']}-{name}-{os.environ['OMOP_S3_SUFFIX']}"


def split(uri: str) -> tuple[str, str]:
    if not uri.startswith("s3://"):
        raise ValueError(f"not an s3:// URI: {uri!r}")
    name, _, key = uri[5:].partition("/")
    return name, key


def join(location: str, *parts: str) -> str:
    if location.startswith("s3://"):
        return "/".join([location.rstrip("/"), *parts])
    return str(Path(location, *parts))


def root(layer: str, source: str) -> str:
    """The folder of a source in a layer."""
    if not is_s3():
        return str(layer_path(layer, source))
    name, prefix = S3_LAYERS[layer]
    return f"s3://{bucket(name)}/{prefix}{source}"


def data_location(relative: str) -> str:
    """A path recorded relative to the repository (e.g. a Bronze ledger entry 'data/bronze/<source>/...')."""
    if not is_s3():
        return str(repo_root() / relative)
    parts = Path(relative).as_posix().split("/")
    if len(parts) < 3 or parts[0] != "data":
        raise ValueError(f"not a lakehouse path: {relative!r}")
    return join(root(parts[1], parts[2]), *parts[3:])


def exists(location: str) -> bool:
    if not location.startswith("s3://"):
        return Path(location).exists()
    name, key = split(location)
    response = s3_client().list_objects_v2(Bucket=name, Prefix=key, MaxKeys=1)
    return response.get("KeyCount", 0) > 0


def read_text(location: str) -> str:
    if not location.startswith("s3://"):
        return Path(location).read_text(encoding="utf-8")
    name, key = split(location)
    return s3_client().get_object(Bucket=name, Key=key)["Body"].read().decode("utf-8")


def write_text(location: str, text: str) -> None:
    if not location.startswith("s3://"):
        Path(location).write_text(text, encoding="utf-8")
        return
    name, key = split(location)
    s3_client().put_object(Bucket=name, Key=key, Body=text.encode("utf-8"))


def replace_text(location: str, text: str) -> None:
    """Write a small file so that a reader sees the old or the new content, never a partial one: locally a temporary
    file renamed over the target (os.replace), on S3 one PUT (a single object is replaced atomically)."""
    if location.startswith("s3://"):
        write_text(location, text)
        return
    target = Path(location)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f".{target.name}.tmp-{os.getpid()}")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, target)


def delete_prefix(location: str) -> int:
    """Delete every object under an s3:// prefix; returns the number deleted."""
    name, key = split(location.rstrip("/") + "/")
    client = s3_client()
    deleted = 0
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=name, Prefix=key):
        objects = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if objects:
            client.delete_objects(Bucket=name, Delete={"Objects": objects, "Quiet": True})
            deleted += len(objects)
    return deleted


def pointer(layer: str, source: str, table: str) -> dict | None:
    location = join(root(layer, source), table, POINTER)
    return json.loads(read_text(location)) if exists(location) else None


def published(layer: str, source: str, table: str) -> str | None:
    """The published table to read, or None when nothing is published yet."""
    if not is_s3():
        path = layer_path(layer, source, table)
        return str(path) if path.exists() else None
    current = pointer(layer, source, table)
    return join(root(layer, source), table, f"run={current['run_id']}") if current else None


def staged(layer: str, source: str, table: str, run_id: str) -> str:
    """Where a run writes a table before publishing it."""
    if not is_s3():
        return str(local_publish.staging_dir(layer, source, run_id) / table)
    return join(root(layer, source), table, f"run={run_id}")


def work(layer: str, source: str, run_id: str) -> str:
    """Scratch folder of a run for intermediate results; removed by cleanup()."""
    if not is_s3():
        return str(local_publish.staging_dir(layer, source, run_id) / "_work")
    return f"s3://{bucket('artifacts')}/scratch/{layer}/{source}/{run_id}"


def publish(layer: str, source: str, table: str, run_id: str) -> None:
    """Make the run's staged table the published one."""
    if not is_s3():
        final = layer_path(layer, source, table)
        final.parent.mkdir(parents=True, exist_ok=True)
        local_publish.publish(local_publish.staging_dir(layer, source, run_id) / table, final)
        return
    before = pointer(layer, source, table)
    write_text(join(root(layer, source), table, POINTER),
               json.dumps({"run_id": run_id, "previous_run_id": before["run_id"] if before else None,
                           "published_at": datetime.now(UTC).isoformat(timespec="seconds")}) + "\n")
    keep = {run_id, before["run_id"] if before else None}
    name, key = split(join(root(layer, source), table) + "/")
    response = s3_client().list_objects_v2(Bucket=name, Prefix=key, Delimiter="/")
    for common in response.get("CommonPrefixes", []):
        folder = common["Prefix"][len(key):].rstrip("/")
        if folder.startswith("run=") and folder[4:] not in keep:
            delete_prefix(f"s3://{name}/{common['Prefix']}")


def cleanup(layer: str, source: str, run_id: str, tables: list[str]) -> None:
    """After a run, published or not: remove what it staged but did not publish, and its scratch folder."""
    if not is_s3():
        local_publish.drop_staging(layer, source, run_id)
        return
    for table in tables:
        current = pointer(layer, source, table)
        if not current or current["run_id"] != run_id:
            delete_prefix(staged(layer, source, table, run_id))
    delete_prefix(work(layer, source, run_id))
