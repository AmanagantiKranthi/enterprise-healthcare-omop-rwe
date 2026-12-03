"""Vocabulary snapshot: the OHDSI vocabulary rows the OMOP transforms need, PostgreSQL → Parquet.

Usage (Spark container):
    python3.11 -m omop_lakehouse.silver.vocab_snapshot
    python3.11 -m omop_lakehouse.silver.vocab_snapshot --force

Configured in config/lakehouse/silver.yaml (`vocabulary`). Writes data/silver/vocab/:
    concept_source/  every concept of the source vocabularies (valid or not: the spec matches codes first)
    maps_to/         their 'Maps to' relationships with the target concept's domain, vocabulary, class, standard
                     flag and validity (unfiltered: the transform applies the spec's validity rules)
    concept_unit/    concepts of the unit vocabularies (UCUM), matched by code to source units      (optional)
    stcm/            the project's SOURCE_TO_CONCEPT_MAP rows (a committed CSV, scripts/custom_mappings.py)  (optional)
    stcm_target/     the target concepts of those rows                                              (optional)
    drug_ingredient/ drug concept -> ingredient (concept_ancestor), for the drugs the NDC 'Maps to' rows and the
                     custom map can produce; used for DRUG_ERA                                      (optional)
    _snapshot.json   vocabulary release, run id, row counts, SHA-256 of the custom map CSV
Each table's rows are counted in PostgreSQL and in the written files; they must be equal. The whole folder is
swapped in only after both checks pass. Skipped when the same release is already there (unless --force).
Evidence (aggregate counts only): docs/evidence/vocab_snapshot.md. Vocabulary files stay local (git-ignored).
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import shutil
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from omop_lakehouse.common import jdbc
from omop_lakehouse.common.paths import layer_path, repo_root
from omop_lakehouse.common.runlog import RunContext, utc_now
from omop_lakehouse.common.spark import get_spark

Reader = Callable[[str], DataFrame]


class SnapshotError(RuntimeError):
    """The snapshot does not match the database; nothing is published."""


def load_config() -> dict[str, Any]:
    config = yaml.safe_load((repo_root() / "config" / "lakehouse" / "silver.yaml").read_text(encoding="utf-8"))
    cfg = config["vocabulary"]
    jdbc.check_identifier(cfg["schema"])
    return cfg


def literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def stcm_rows(cfg: dict[str, Any]) -> list[dict[str, str]]:
    """The committed SOURCE_TO_CONCEPT_MAP CSV (empty list when not configured)."""
    if not cfg.get("source_to_concept_map"):
        return []
    path = repo_root() / cfg["source_to_concept_map"]
    if not path.exists():
        raise SnapshotError(f"{cfg['source_to_concept_map']} not found (run scripts/custom_mappings.py)")
    with path.open(encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def id_list(ids: list[int]) -> str:
    return ", ".join(str(int(i)) for i in sorted(set(ids))) or "NULL"


def queries(cfg: dict[str, Any], stcm_targets: list[int] = ()) -> dict[str, str]:
    schema = jdbc.check_identifier(cfg["schema"])
    vocabularies = ", ".join(literal(v) for v in cfg["source_vocabularies"])
    concept_columns = ("concept_id, concept_name, domain_id, vocabulary_id, concept_class_id, standard_concept, "
                       "concept_code, valid_start_date, valid_end_date, invalid_reason")
    extra = {}
    if cfg.get("unit_vocabularies"):
        units = ", ".join(literal(v) for v in cfg["unit_vocabularies"])
        extra["concept_unit"] = f"SELECT {concept_columns} FROM {schema}.concept WHERE vocabulary_id IN ({units})"
    if cfg.get("source_to_concept_map"):
        extra["stcm_target"] = (f"SELECT {concept_columns} FROM {schema}.concept "
                                f"WHERE concept_id IN ({id_list(list(stcm_targets))})")
    if cfg.get("drug_ingredient"):
        drug = cfg["drug_ingredient"]
        drug_vocabularies = ", ".join(literal(v) for v in drug["vocabularies"])
        extra["drug_ingredient"] = (
            "SELECT DISTINCT ca.descendant_concept_id AS drug_concept_id, ca.ancestor_concept_id AS "
            f"ingredient_concept_id FROM {schema}.concept_ancestor ca "
            f"JOIN {schema}.concept a ON a.concept_id = ca.ancestor_concept_id "
            f"AND a.vocabulary_id IN ({drug_vocabularies}) AND a.concept_class_id = {literal(drug['concept_class'])} "
            "AND a.standard_concept = 'S' AND a.invalid_reason IS NULL "
            "WHERE ca.descendant_concept_id IN ("
            f"SELECT r.concept_id_2 FROM {schema}.concept_relationship r "
            f"JOIN {schema}.concept s ON s.concept_id = r.concept_id_1 "
            f"JOIN {schema}.concept t ON t.concept_id = r.concept_id_2 AND t.domain_id = 'Drug' "
            f"WHERE s.vocabulary_id IN ({vocabularies}) AND r.relationship_id = {literal(cfg['relationship'])} "
            f"UNION SELECT concept_id FROM {schema}.concept WHERE concept_id IN ({id_list(list(stcm_targets))}) "
            "AND domain_id = 'Drug')")
    return {
        "concept_source": (
            "SELECT concept_id, concept_name, domain_id, vocabulary_id, concept_class_id, standard_concept, "
            f"concept_code, valid_start_date, valid_end_date, invalid_reason FROM {schema}.concept "
            f"WHERE vocabulary_id IN ({vocabularies})"),
        "maps_to": (
            "SELECT r.concept_id_1, r.concept_id_2, r.relationship_id, r.valid_start_date, r.valid_end_date, "
            "r.invalid_reason, t.domain_id AS target_domain_id, t.vocabulary_id AS target_vocabulary_id, "
            "t.concept_class_id AS target_concept_class_id, t.standard_concept AS target_standard_concept, "
            f"t.invalid_reason AS target_invalid_reason FROM {schema}.concept_relationship r "
            f"JOIN {schema}.concept s ON s.concept_id = r.concept_id_1 "
            f"JOIN {schema}.concept t ON t.concept_id = r.concept_id_2 "
            f"WHERE s.vocabulary_id IN ({vocabularies}) AND r.relationship_id = {literal(cfg['relationship'])}"),
        **extra,
    }


def release(read: Reader, cfg: dict[str, Any]) -> dict[str, str]:
    """Vocabulary versions: the release ('None' row) and each source vocabulary."""
    schema = jdbc.check_identifier(cfg["schema"])
    wanted = ["None", *cfg["source_vocabularies"], *cfg.get("unit_vocabularies", []),
              *cfg.get("drug_ingredient", {}).get("vocabularies", [])]
    rows = read(f"SELECT vocabulary_id, vocabulary_version FROM {schema}.vocabulary "
                f"WHERE vocabulary_id IN ({', '.join(literal(v) for v in wanted)})").collect()
    versions = {r["vocabulary_id"]: r["vocabulary_version"] for r in rows}
    missing = [v for v in wanted if v not in versions]
    if missing:
        raise SnapshotError(f"vocabulary rows missing in {schema}.vocabulary: {missing}")
    return versions


def snapshot_dir() -> Path:
    return layer_path("silver", "vocab")


def current() -> dict[str, Any] | None:
    path = snapshot_dir() / "_snapshot.json"
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None


def summary(concepts: DataFrame, maps_to: DataFrame) -> dict[str, Any]:
    """Aggregate counts per source vocabulary (vocabulary statistics, no patient data)."""
    valid_standard = maps_to.where(F.col("invalid_reason").isNull() & (F.col("target_standard_concept") == "S")
                                   & F.col("target_invalid_reason").isNull())
    mapped = valid_standard.select(F.col("concept_id_1").alias("concept_id")).distinct().withColumn("mapped", F.lit(1))
    valid = F.col("invalid_reason").isNull()
    has_map = F.col("mapped").isNotNull()
    per_vocab = (concepts.join(mapped, "concept_id", "left").groupBy("vocabulary_id")
                 .agg(F.count(F.lit(1)).alias("concepts"),
                      F.sum(F.when(valid, 1).otherwise(0)).alias("valid"),
                      F.sum(F.when(valid & has_map, 1).otherwise(0)).alias("valid_mapped"),
                      F.sum(F.when(~valid & has_map, 1).otherwise(0)).alias("invalid_mapped")).collect())
    domains = (valid_standard.join(concepts.select(F.col("concept_id").alias("concept_id_1"), "vocabulary_id"),
                                   "concept_id_1")
               .groupBy("vocabulary_id", "target_domain_id").count().collect())
    return {"vocabularies": {r["vocabulary_id"]: {"concepts": r["concepts"], "valid": r["valid"],
                                                  "valid_mapped": r["valid_mapped"],
                                                  "invalid_mapped": r["invalid_mapped"]}
                             for r in sorted(per_vocab, key=lambda r: r["vocabulary_id"])},
            "target_domains": {f"{r['vocabulary_id']}|{r['target_domain_id']}": r["count"]
                               for r in sorted(domains, key=lambda r: (r["vocabulary_id"], r["target_domain_id"]))}}


def run_snapshot(spark: SparkSession, read: Reader, *, force: bool = False,
                 run: RunContext | None = None) -> tuple[dict[str, Any], RunContext]:
    run = run or RunContext("vocab_snapshot")
    cfg = load_config()
    with run.step("vocab_snapshot", schema=cfg["schema"], vocabularies=cfg["source_vocabularies"]) as record:
        versions = release(read, cfg)
        stcm = stcm_rows(cfg)
        stcm_sha = (hashlib.sha256((repo_root() / cfg["source_to_concept_map"]).read_bytes()).hexdigest()
                    if stcm else None)
        existing = current()
        same = (existing and existing["versions"] == versions and existing["config"] == cfg
                and existing.get("stcm_sha256") == stcm_sha)
        if same and not force:
            # statistics recomputed from the files, so the evidence always reflects the current code
            stats = summary(spark.read.parquet(str(snapshot_dir() / "concept_source")),
                            spark.read.parquet(str(snapshot_dir() / "maps_to")))
            result = dict(existing, **stats, status="skipped",
                          note=f"release already snapshotted in run {existing['run_id']}")
            record["outputs"] = {"status": "skipped"}
            return result, run
        target = snapshot_dir()
        tmp = target.with_name(f".tmp-vocab-{run.run_id}")
        published = False
        try:
            rows: dict[str, dict[str, int]] = {}
            if cfg.get("source_to_concept_map"):
                columns = ["source_code", "source_concept_id", "source_vocabulary_id", "source_code_description",
                           "target_concept_id", "target_vocabulary_id", "valid_start_date", "valid_end_date",
                           "invalid_reason"]
                frame = spark.createDataFrame([[r[c] for c in columns] for r in stcm],
                                              ", ".join(f"{c} string" for c in columns))
                frame = (frame.withColumn("source_concept_id", F.col("source_concept_id").cast("int"))
                         .withColumn("target_concept_id", F.col("target_concept_id").cast("int"))
                         .withColumn("valid_start_date", F.to_date("valid_start_date"))
                         .withColumn("valid_end_date", F.to_date("valid_end_date"))
                         .withColumn("invalid_reason", F.expr("nullif(invalid_reason, '')")))
                frame.coalesce(1).write.mode("errorifexists").parquet(str(tmp / "stcm"))
                in_files = spark.read.parquet(str(tmp / "stcm")).count()
                rows["stcm"] = {"database": len(stcm), "files": in_files}      # "database" = rows in the CSV
                if in_files != len(stcm):
                    raise SnapshotError(f"stcm: {len(stcm):,} rows in the CSV, {in_files:,} in the files")
            stcm_targets = [int(r["target_concept_id"]) for r in stcm]
            for name, sql in queries(cfg, stcm_targets).items():
                in_db = read(f"SELECT count(*) AS n FROM ({sql}) q").first()["n"]
                read(sql).coalesce(1).write.mode("errorifexists").parquet(str(tmp / name))
                in_files = spark.read.parquet(str(tmp / name)).count()
                rows[name] = {"database": int(in_db), "files": in_files}
                if in_db != in_files:
                    raise SnapshotError(f"{name}: {in_db:,} rows in the database, {in_files:,} in the files")
            stats = summary(spark.read.parquet(str(tmp / "concept_source")), spark.read.parquet(str(tmp / "maps_to")))
            if cfg.get("source_to_concept_map"):
                missing = set(stcm_targets) - {r["concept_id"] for r in
                                               spark.read.parquet(str(tmp / "stcm_target")).collect()}
                if missing:
                    raise SnapshotError(f"stcm targets not in the vocabulary: {sorted(missing)[:10]}")
            result = {"run_id": run.run_id, "created_at": utc_now(), "config": cfg, "versions": versions,
                      "stcm_sha256": stcm_sha, "rows": rows, **stats}
            (tmp / "_snapshot.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
            old = target.with_name(f".old-vocab-{run.run_id}")
            if target.exists():
                target.rename(old)
            tmp.rename(target)
            shutil.rmtree(old, ignore_errors=True)
            published = True
        finally:
            if not published:
                shutil.rmtree(tmp, ignore_errors=True)
        record["outputs"] = {name: r["files"] for name, r in rows.items()}
    return dict(result, status="written", note=""), run


def write_evidence(result: dict[str, Any], run: RunContext) -> Path:
    lines = [
        "# Vocabulary snapshot", "",
        f"Generated by `omop_lakehouse.silver.vocab_snapshot` at {utc_now()} (UTC). Aggregate counts only; the "
        "vocabulary files stay local (git-ignored, OHDSI Athena licence terms apply).", "",
        "| Item | Value |", "| --- | --- |",
        f"| Status | **PASS** ({result['status']}) |",
        f"| Run id | `{run.run_id}`; snapshot from run `{result['run_id']}` at {result['created_at']} |",
        f"| Code | package SHA-256 `{run.code_sha256[:16]}`; git HEAD at run time "
        f"`{(run.git_commit or 'unknown')[:12]}` |",
        f"| Source | PostgreSQL schema `{result['config']['schema']}`; vocabularies "
        f"{', '.join(result['config']['source_vocabularies'])}; relationship "
        f"'{result['config']['relationship']}' |",
        f"| Release | {result['versions']['None']} |",
        f"| Output | `data/silver/vocab/<table>/` ({', '.join(result['rows'])}), `_snapshot.json` |",
        f"| Custom map | {'`' + result['config']['source_to_concept_map'] + '` SHA-256 `' + result['stcm_sha256'][:16] + '`' if result.get('stcm_sha256') else '-'} |",  # noqa: E501
        "",
        "| Table | Rows in PostgreSQL (stcm: in the CSV) | Rows in Parquet | Check |", "| --- | ---: | ---: | --- |"]
    for name, r in result["rows"].items():
        check = "ok" if r["database"] == r["files"] else "MISMATCH"
        lines.append(f"| {name} | {r['database']:,} | {r['files']:,} | {check} |")
    lines += ["", "Mapped = has a valid 'Maps to' to a valid standard concept. Invalid (deprecated or updated) source "
              "concepts can still be mapped; the spec matches source codes whatever their validity.", "",
              "| Vocabulary | Version | Concepts | Valid | Valid and mapped | Invalid but mapped |",
              "| --- | --- | ---: | ---: | ---: | ---: |"]
    for vocabulary, v in result["vocabularies"].items():
        lines.append(f"| {vocabulary} | {result['versions'].get(vocabulary, '-')} | {v['concepts']:,} | "
                     f"{v['valid']:,} | {v['valid_mapped']:,} | {v['invalid_mapped']:,} |")
    lines += ["", "| Vocabulary | Target domain (valid standard targets) | 'Maps to' rows |", "| --- | --- | ---: |"]
    for key, n in result["target_domains"].items():
        vocabulary, domain = key.split("|", 1)
        lines.append(f"| {vocabulary} | {domain} | {n:,} |")
    path = repo_root() / "docs" / "evidence" / "vocab_snapshot.md"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        handle.write("\n".join(lines) + "\n")
    return path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Vocabulary snapshot: PostgreSQL vocabulary rows to Parquet.")
    parser.add_argument("--force", action="store_true", help="write again even if the release is already there")
    args = parser.parse_args(argv)
    spark = get_spark("vocab_snapshot", jdbc=True)
    run = RunContext("vocab_snapshot")
    try:
        result, run = run_snapshot(spark, lambda sql: jdbc.read_query(spark, sql), force=args.force, run=run)
    except Exception as exc:  # noqa: BLE001 - reported as FAIL with the run manifest; details in the run log
        manifest = run.finish("failed")
        first_line = str(exc).strip().splitlines()[0][:200] if str(exc).strip() else ""
        print(f"FAIL: {type(exc).__name__}: {first_line}. Run manifest -> "
              f"{manifest.relative_to(repo_root()).as_posix()}")
        spark.stop()
        return 1
    for name, r in result["rows"].items():
        print(f"{name:<15} database {r['database']:>9,}  parquet {r['files']:>9,}")
    evidence = write_evidence(result, run)
    manifest = run.finish("succeeded")
    print(f"\nPASS ({result['status']}): release {result['versions']['None']}. Evidence -> "
          f"{evidence.relative_to(repo_root()).as_posix()}; run manifest -> "
          f"{manifest.relative_to(repo_root()).as_posix()}")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
