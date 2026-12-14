"""Silver snapshots: which version of every Silver table of a source belongs together (audit M2, ADR-011).

A Silver run in which every selected table passed publishes those tables together and then commits one manifest,
data/silver/<source>/_snapshots/<snapshot id>.json (the snapshot id is the Silver run id), and points
_snapshots/_current.json at it (written last, replaced atomically). A failed run commits nothing, so the current
snapshot still names the tables of the last good run.

Per table the manifest names the version (for a Parquet table: the Silver run that published it), the fingerprint,
the Bronze batches it was built from, and `validated_against`: the version of each referenced parent table that its
reference checks ran against. A snapshot is consistent when it lists every table it must list and every table was
checked against exactly the parent versions in the same snapshot. Tables a run did not rebuild are carried over from
the previous snapshot, and a run that rebuilds a parent without its children cannot commit.

Readers (the CDM builds) take the current snapshot, or a named one, and read every table at the version it names. A
Parquet table keeps only its published version: its `_lineage.json` must name the same Silver run and fingerprint as
the snapshot, or the read is refused (for example after a run that stopped between publishing and committing). A
Delta table (incremental, silver/incremental.py) is read at the snapshot's Delta version (time travel) and must have
the snapshot's row count and fingerprint, so an older snapshot can be rebuilt while its versions are kept.
`allow_mismatch` reads anyway and reports every problem.
"""

from __future__ import annotations

import json
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from omop_lakehouse.common import lake
from omop_lakehouse.common.runlog import utc_now

DIRECTORY = "_snapshots"
CURRENT = "_current.json"
FORMATS = ("parquet", "delta")


class SnapshotError(RuntimeError):
    """A Silver snapshot is missing, inconsistent, or does not match the published tables."""


def directory(source: str) -> str:
    return lake.join(lake.root("silver", source), DIRECTORY)


def load(source: str, snapshot_id: str) -> dict[str, Any]:
    location = lake.join(directory(source), f"{snapshot_id}.json")
    if not lake.exists(location):
        raise SnapshotError(f"Silver snapshot {snapshot_id!r} of {source} not found")
    manifest: dict[str, Any] = json.loads(lake.read_text(location))
    return manifest


def current(source: str) -> dict[str, Any] | None:
    """The committed snapshot readers use, or None before the first one."""
    location = lake.join(directory(source), CURRENT)
    if not lake.exists(location):
        return None
    return load(source, json.loads(lake.read_text(location))["snapshot_id"])


def table_entry(*, version: str | int, fingerprint: str, rows: int, quarantine_rows: int, bronze: list[str],
                validated_against: dict[str, str], built_by: str, fmt: str = "parquet") -> dict[str, Any]:
    if fmt not in FORMATS:
        raise SnapshotError(f"unknown table format {fmt!r}")
    return {"format": fmt, "version": version, "fingerprint": fingerprint, "rows": rows,
            "quarantine_rows": quarantine_rows, "bronze": bronze, "validated_against": validated_against,
            "built_by": built_by}


def problems(manifest: dict[str, Any], required: list[str] | tuple[str, ...]) -> list[str]:
    """Why a snapshot is not consistent: tables missing, or a table checked against another version of a parent."""
    tables = manifest["tables"]
    found = []
    missing = [t for t in required if t not in tables]
    if missing:
        found.append(f"tables missing from the snapshot: {missing}")
    for name in sorted(tables):
        for parent, version in sorted((tables[name].get("validated_against") or {}).items()):
            have = tables.get(parent, {}).get("version")
            if have != version:
                found.append(f"{name} was checked against {parent} {version}, the snapshot has {parent} {have} "
                             f"(rebuild {name})")
    return found


def commit(source: str, manifest: dict[str, Any]) -> None:
    """Write the manifest, then point _current.json at it (in that order: the pointer never names a missing file)."""
    snapshot_id = manifest["snapshot_id"]
    lake.replace_text(lake.join(directory(source), f"{snapshot_id}.json"), json.dumps(manifest, indent=2) + "\n")
    lake.replace_text(lake.join(directory(source), CURRENT),
                      json.dumps({"snapshot_id": snapshot_id, "committed_at": utc_now()}) + "\n")


def published_lineage(source: str, table: str) -> dict[str, Any] | None:
    """The `_lineage.json` of the published table (with its location under `path`), or None."""
    path = lake.published("silver", source, table)
    if path is None or not lake.exists(lake.join(path, "_lineage.json")):
        return None
    info: dict[str, Any] = json.loads(lake.read_text(lake.join(path, "_lineage.json")))
    return {**info, "path": path}


def read_delta(spark: SparkSession, source: str, table: str,
               entry: dict[str, Any]) -> tuple[DataFrame | None, str | None]:
    """A Delta table at the snapshot's version (time travel), checked against the snapshot's row count and fingerprint.
    Returns (frame, problem); the frame is None when the version cannot be read."""
    from omop_lakehouse.silver import incremental  # local import: silver imports this module
    from omop_lakehouse.silver.build import fingerprint

    path = incremental.location("silver", source, table)
    try:
        frame = incremental.read_version(spark, path, entry["version"])
        rows = frame.count()
    except Exception as exc:  # noqa: BLE001 - a missing or vacuumed version is reported, not raised here
        return None, f"{table}: Delta version {entry['version']} cannot be read ({type(exc).__name__})"
    if (rows, fingerprint(frame)) != (entry["rows"], entry["fingerprint"]):
        return frame, f"{table}: Delta version {entry['version']} does not match the snapshot's rows and fingerprint"
    return frame, None


def read(spark: SparkSession, source: str, tables: list[str] | tuple[str, ...], *, snapshot_id: str | None = None,
         allow_mismatch: bool = False) -> tuple[dict[str, DataFrame], dict[str, Any], dict[str, Any]]:
    """The Silver tables of one snapshot: (frames, lineage per table, snapshot info for the CDM lineage)."""
    manifest = load(source, snapshot_id) if snapshot_id else current(source)
    if manifest is None:
        raise SnapshotError(f"no Silver snapshot for {source}: run omop_lakehouse.silver.build for every table first")
    found = problems(manifest, tables)
    frames: dict[str, DataFrame] = {}
    lineage: dict[str, Any] = {}
    for table in tables:
        entry = manifest["tables"].get(table)
        if entry is not None and entry["format"] == "delta":
            frame, problem = read_delta(spark, source, table, entry)
            if problem:
                found.append(problem)
            if frame is not None:
                frames[table] = frame
                lineage[table] = {"silver_run_id": entry["built_by"], "silver_rows": entry["rows"],
                                  "fingerprint": entry["fingerprint"], "delta_version": entry["version"]}
            continue
        info = published_lineage(source, table)
        if info is None:
            found.append(f"{table}: no published Silver table")
            continue
        if entry is not None and (info["silver_run_id"], info["fingerprint"]) != (entry["version"],
                                                                                   entry["fingerprint"]):
            found.append(f"{table}: the published table is run {info['silver_run_id']} (fingerprint "
                         f"{info['fingerprint']}), the snapshot names run {entry['version']} (fingerprint "
                         f"{entry['fingerprint']})")
        frames[table] = spark.read.parquet(info["path"])
        lineage[table] = {k: info[k] for k in ("silver_run_id", "silver_rows", "fingerprint")}
    unreadable = [t for t in tables if t not in frames]
    if unreadable or (found and not allow_mismatch):
        raise SnapshotError(f"Silver snapshot {manifest['snapshot_id']} of {source} cannot be used: "
                            + "; ".join(found)
                            + ("" if unreadable else " (rerun Silver, or pass --allow-snapshot-mismatch)"))
    info = {"snapshot_id": manifest["snapshot_id"], "created_at": manifest["created_at"],
            "consistent": not found, "problems": found}
    return frames, lineage, info
