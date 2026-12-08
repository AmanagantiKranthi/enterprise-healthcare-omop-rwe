"""AWS Glue entry point: one step of the omop_lakehouse pipeline on S3 (ADR-008 AW-12).

The job unpacks the code + config bundle made by scripts/aws_glue.py, points the pipeline at the S3 buckets
(common/lake.py) and runs the step's own main(), the same code the local container runs. Afterwards it registers
the published tables in the Glue Data Catalog and copies the step's evidence and run manifest to
s3://<artifacts>/runs/<job run id>/.

Job arguments (scripts/aws_glue.py run sets them):
    --step           silver | omop | omop_claims
    --source         source id, e.g. mimic_iv_demo
    --bundle         s3:// URI of the bundle zip
    --git_commit     commit the bundle was built from
    --s3_prefix      bucket name prefix (omop-lakehouse-dev)
    --s3_suffix      bucket name suffix (the account ID)
    --catalog_database  Glue Data Catalog database
    --shuffle_partitions   optional: Spark shuffle partitions (common/spark.py SPARK_SHUFFLE_PARTITIONS)
"""

from __future__ import annotations

import importlib
import io
import os
import sys
import time
import zipfile
from pathlib import Path

import boto3
from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession

ROOT = Path("/tmp/omop_repo")  # noqa: S108 - the Glue driver's own local disk
STEPS = {
    "silver": ("omop_lakehouse.silver.build", [], "silver"),
    "omop": ("omop_lakehouse.omop.build", ["--skip-database"], "omop"),
    "omop_claims": ("omop_lakehouse.omop.claims_build", ["--skip-database"], "omop"),
}
PARQUET_IO = {
    "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
    "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
    "SerdeInfo": {"SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"},
}


def unpack(bundle: str) -> None:
    bucket, key = bundle[5:].split("/", 1)
    data = boto3.client("s3").get_object(Bucket=bucket, Key=key)["Body"].read()
    zipfile.ZipFile(io.BytesIO(data)).extractall(ROOT)
    sys.path.insert(0, str(ROOT / "src"))


def published_tables(lake, layer: str, source: str) -> list[str]:
    """Tables under a layer/source that have a _current.json pointer (key maps excluded)."""
    name, key = lake.split(lake.root(layer, source) + "/")
    folders = lake.s3_client().list_objects_v2(Bucket=name, Prefix=key, Delimiter="/").get("CommonPrefixes", [])
    tables = [f["Prefix"][len(key):].rstrip("/") for f in folders]
    return [t for t in tables if not t.startswith("_") and lake.pointer(layer, source, t)]


def register(spark: SparkSession, lake, database: str, layer: str, source: str) -> list[str]:
    """Create or update one catalog table per published table, located at the published run."""
    glue = boto3.client("glue")
    names = []
    for table in published_tables(lake, layer, source):
        location = lake.published(layer, source, table)
        columns = [{"Name": f.name, "Type": f.dataType.simpleString()}
                   for f in spark.read.parquet(location).schema.fields]
        name = f"{layer}_{source}_{table}" if layer != "omop" else f"{source}_{table}"
        run_id = lake.pointer(layer, source, table)["run_id"]
        table_input = {"Name": name, "TableType": "EXTERNAL_TABLE",
                       "Parameters": {"classification": "parquet", "run_id": run_id},
                       "StorageDescriptor": {"Columns": columns, "Location": location + "/", **PARQUET_IO}}
        try:
            glue.update_table(DatabaseName=database, TableInput=table_input)
        except glue.exceptions.EntityNotFoundException:
            glue.create_table(DatabaseName=database, TableInput=table_input)
        names.append(name)
    return names


def copy_outputs(lake, job_run_id: str, started: float) -> list[str]:
    """Evidence files written by this run and the run manifests/logs, to the artifacts bucket."""
    target = f"s3://{lake.bucket('artifacts')}/runs/{job_run_id}"
    copied = []
    for folder, prefix in ((ROOT / "docs" / "evidence", "evidence"), (ROOT / "data" / "_runs", "_runs")):
        for path in sorted(folder.glob("*")) if folder.is_dir() else []:
            if path.is_file() and path.stat().st_mtime >= started:
                lake.write_text(f"{target}/{prefix}/{path.name}", path.read_text(encoding="utf-8"))
                copied.append(f"{prefix}/{path.name}")
    return copied


def optional(name: str) -> str | None:
    """An optional job argument (getResolvedOptions makes every name it is given required)."""
    flag = f"--{name}"
    return sys.argv[sys.argv.index(flag) + 1] if flag in sys.argv[:-1] else None


def main() -> int:
    # JOB_RUN_ID is not asked for: getResolvedOptions always adds Glue's reserved --JOB_RUN_ID itself (asking again
    # fails with "conflicting option string") and returns it with the other values.
    args = getResolvedOptions(sys.argv, ["step", "source", "bundle", "git_commit", "s3_prefix", "s3_suffix",
                                         "catalog_database"])
    started = time.time()
    unpack(args["bundle"])
    os.environ.update(OMOP_REPO_ROOT=str(ROOT), OMOP_LAKE="s3", OMOP_S3_PREFIX=args["s3_prefix"],
                      OMOP_S3_SUFFIX=args["s3_suffix"], OMOP_GIT_COMMIT=args["git_commit"])
    if optional("shuffle_partitions"):          # the step's get_spark() reads it; a runtime setting, so it applies
        os.environ["SPARK_SHUFFLE_PARTITIONS"] = optional("shuffle_partitions")
    module_name, extra, layer = STEPS[args["step"]]

    # One session for the whole job. The step's get_spark() reuses it (its local-mode settings do not apply on a
    # cluster) and its spark.stop() is skipped here: the catalog update below still needs the session.
    spark = SparkSession.builder.getOrCreate()
    spark.stop = lambda: None

    from omop_lakehouse.common import lake
    from omop_lakehouse.common.specs import load_spec

    code = importlib.import_module(module_name).main(["--source", args["source"], *extra])
    print(f"step {args['step']} {args['source']}: exit {code}")
    if code == 0:
        source = args["source"]
        if layer == "omop":
            source = load_spec(args["source"] if args["step"] == "omop" else "cms_desynpuf_sample1",
                               "person")["target"]["schema"]
        names = register(spark, lake, args["catalog_database"], layer, source)
        print(f"catalog {args['catalog_database']}: {len(names)} tables")
    print("outputs:", ", ".join(copy_outputs(lake, args.get("JOB_RUN_ID") or "unknown-run", started)))
    if code != 0:
        raise RuntimeError(f"step {args['step']} failed (exit {code}); evidence copied to the artifacts bucket")
    return code


if __name__ == "__main__":
    main()
