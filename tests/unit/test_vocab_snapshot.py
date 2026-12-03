"""Vocabulary snapshot against small in-memory vocabulary tables (Spark global temp views stand in for PostgreSQL):
selection of source concepts and 'Maps to' rows, count check, skip on the same release, summary statistics."""

from __future__ import annotations

import json
from datetime import date

import pytest

from omop_lakehouse.common.runlog import RunContext
from omop_lakehouse.silver import vocab_snapshot

CONFIG = """
sources: {}
vocabulary: {schema: global_temp, source_vocabularies: [ICD9CM, ICD10CM], relationship: Maps to}
"""
START, END = date(2000, 1, 1), date(2099, 12, 31)
CONCEPTS = [  # concept_id, domain, vocabulary, standard, code, invalid_reason
    (100, "Condition", "ICD10CM", None, "A00", None),
    (101, "Observation", "ICD10CM", None, "Z99", None),
    (102, "Condition", "ICD9CM", None, "001", "D"),
    (103, "Condition", "ICD9CM", None, "002", None),
    (104, "Condition", "ICD9CM", None, "003", "U"),
    (200, "Measurement", "LOINC", "S", "1-8", None),
    (900, "Condition", "SNOMED", "S", "1", None),
    (901, "Observation", "SNOMED", "S", "2", None),
    (902, "Condition", "SNOMED", None, "3", None),
]
RELATIONSHIPS = [(100, 900, "Maps to", None), (101, 901, "Maps to", None), (102, 900, "Maps to", "D"),
                 (103, 902, "Maps to", None), (104, 900, "Maps to", None), (200, 900, "Maps to", None),
                 (100, 900, "Is a", None)]


def views(spark, vocabularies):
    concept = [(i, f"name {i}", d, v, "class", s, c, START, END, r) for i, d, v, s, c, r in CONCEPTS]
    spark.createDataFrame(concept, "concept_id int, concept_name string, domain_id string, vocabulary_id string, "
                          "concept_class_id string, standard_concept string, concept_code string, "
                          "valid_start_date date, valid_end_date date, invalid_reason string"
                          ).createOrReplaceGlobalTempView("concept")
    spark.createDataFrame([(a, b, rel, START, END, r) for a, b, rel, r in RELATIONSHIPS],
                          "concept_id_1 int, concept_id_2 int, relationship_id string, valid_start_date date, "
                          "valid_end_date date, invalid_reason string").createOrReplaceGlobalTempView(
                              "concept_relationship")
    spark.createDataFrame(vocabularies, "vocabulary_id string, vocabulary_version string"
                          ).createOrReplaceGlobalTempView("vocabulary")


@pytest.fixture
def repo(spark, tmp_path, monkeypatch):
    monkeypatch.setenv("OMOP_REPO_ROOT", str(tmp_path))
    (tmp_path / "config" / "lakehouse").mkdir(parents=True)
    (tmp_path / "config" / "lakehouse" / "silver.yaml").write_text(CONFIG, encoding="utf-8")
    views(spark, [("None", "v5.0 TEST"), ("ICD9CM", "ICD9 test"), ("ICD10CM", "ICD10 test")])
    return tmp_path


def snapshot(spark, repo, **kwargs):
    ctx = RunContext("vocab_snapshot", log_dir=repo / "data" / "_runs")
    result, ctx = vocab_snapshot.run_snapshot(spark, spark.sql, run=ctx, **kwargs)
    ctx.finish()
    return result, ctx


def test_snapshot_selects_source_concepts_and_their_maps_to(spark, repo):
    result, _ = snapshot(spark, repo)
    assert result["status"] == "written"
    assert result["rows"] == {"concept_source": {"database": 5, "files": 5}, "maps_to": {"database": 5, "files": 5}}
    out = repo / "data" / "silver" / "vocab"
    ids = sorted(r["concept_id"] for r in spark.read.parquet(str(out / "concept_source")).collect())
    assert ids == [100, 101, 102, 103, 104]
    pairs = sorted((r["concept_id_1"], r["concept_id_2"], r["target_domain_id"], r["target_standard_concept"])
                   for r in spark.read.parquet(str(out / "maps_to")).collect())
    assert pairs == [(100, 900, "Condition", "S"), (101, 901, "Observation", "S"), (102, 900, "Condition", "S"),
                     (103, 902, "Condition", None), (104, 900, "Condition", "S")]
    assert result["vocabularies"] == {
        "ICD10CM": {"concepts": 2, "valid": 2, "valid_mapped": 2, "invalid_mapped": 0},
        "ICD9CM": {"concepts": 3, "valid": 1, "valid_mapped": 0, "invalid_mapped": 1}}
    assert result["target_domains"] == {"ICD10CM|Condition": 1, "ICD10CM|Observation": 1, "ICD9CM|Condition": 1}
    saved = json.loads((out / "_snapshot.json").read_text(encoding="utf-8"))
    assert saved["versions"]["None"] == "v5.0 TEST" and saved["rows"] == result["rows"]


def test_same_release_is_skipped_and_force_writes_again(spark, repo):
    first, _ = snapshot(spark, repo)
    again, _ = snapshot(spark, repo)
    assert again["status"] == "skipped" and again["run_id"] == first["run_id"]
    assert again["vocabularies"] == first["vocabularies"]
    forced, ctx = snapshot(spark, repo, force=True)
    assert forced["status"] == "written" and forced["run_id"] == ctx.run_id != first["run_id"]
    assert [p.name for p in (repo / "data" / "silver").iterdir()] == ["vocab"]


def test_new_release_is_written(spark, repo):
    first, _ = snapshot(spark, repo)
    views(spark, [("None", "v5.0 NEXT"), ("ICD9CM", "ICD9 test"), ("ICD10CM", "ICD10 test")])
    second, _ = snapshot(spark, repo)
    assert second["status"] == "written" and second["versions"]["None"] == "v5.0 NEXT"


def test_missing_vocabulary_row_fails_without_writing(spark, repo):
    views(spark, [("None", "v5.0 TEST"), ("ICD9CM", "ICD9 test")])
    with pytest.raises(vocab_snapshot.SnapshotError, match="ICD10CM"):
        snapshot(spark, repo)
    assert not (repo / "data" / "silver" / "vocab").exists()


def test_evidence_has_aggregates_only(spark, repo):
    result, ctx = snapshot(spark, repo)
    text = vocab_snapshot.write_evidence(result, ctx).read_text(encoding="utf-8")
    assert "| concept_source | 5 | 5 | ok |" in text and "v5.0 TEST" in text
    assert "name 100" not in text and "A00" not in text


WEEK4_CONFIG = """
sources: {}
vocabulary:
  schema: global_temp
  source_vocabularies: [ICD9CM, ICD10CM]
  relationship: Maps to
  unit_vocabularies: [UCUM]
  source_to_concept_map: config/mappings/stcm.csv
  drug_ingredient: {vocabularies: [RxNorm], concept_class: Ingredient}
"""
STCM_CSV = """source_code,source_concept_id,source_vocabulary_id,source_code_description,target_concept_id,\
target_vocabulary_id,valid_start_date,valid_end_date,invalid_reason
50801,0,mimiciv_meas_lab_loinc,A-a gradient,200,LOINC,1970-01-01,2099-12-31,
Metformin 500mg,0,mimiciv_drug_ndc,metformin,600,RxNorm,1970-01-01,2099-12-31,
"""


def test_week4_tables_units_custom_map_and_ingredients(spark, repo):
    (repo / "config" / "lakehouse" / "silver.yaml").write_text(WEEK4_CONFIG, encoding="utf-8")
    (repo / "config" / "mappings").mkdir(parents=True)
    (repo / "config" / "mappings" / "stcm.csv").write_text(STCM_CSV, encoding="utf-8")
    extra = [(300, "mg/dL", "Unit", "UCUM", "Unit", "S", "mg/dL"), (600, "metformin 500 MG", "Drug", "RxNorm",
             "Clinical Drug", "S", "861007"), (601, "metformin", "Drug", "RxNorm", "Ingredient", "S", "6809")]
    concept = [(i, f"name {i}", d, v, "class", s, c, START, END, r) for i, d, v, s, c, r in CONCEPTS]
    concept += [(i, n, d, v, k, s, c, START, END, None) for i, n, d, v, k, s, c in extra]
    spark.createDataFrame(concept, "concept_id int, concept_name string, domain_id string, vocabulary_id string, "
                          "concept_class_id string, standard_concept string, concept_code string, "
                          "valid_start_date date, valid_end_date date, invalid_reason string"
                          ).createOrReplaceGlobalTempView("concept")
    spark.createDataFrame([(600, 601), (601, 601), (600, 600)], "descendant_concept_id int, ancestor_concept_id int"
                          ).selectExpr("ancestor_concept_id", "descendant_concept_id"
                                       ).createOrReplaceGlobalTempView("concept_ancestor")
    views_vocab = [("None", "v5.0 TEST"), ("ICD9CM", "9"), ("ICD10CM", "10"), ("UCUM", "u"), ("RxNorm", "r")]
    spark.createDataFrame(views_vocab, "vocabulary_id string, vocabulary_version string"
                          ).createOrReplaceGlobalTempView("vocabulary")
    result, _ = snapshot(spark, repo)
    out = repo / "data" / "silver" / "vocab"
    assert result["rows"]["stcm"] == {"database": 2, "files": 2}
    assert [r["concept_id"] for r in spark.read.parquet(str(out / "concept_unit")).collect()] == [300]
    assert sorted(r["concept_id"] for r in spark.read.parquet(str(out / "stcm_target")).collect()) == [200, 600]
    pairs = sorted((r["drug_concept_id"], r["ingredient_concept_id"])
                   for r in spark.read.parquet(str(out / "drug_ingredient")).collect())
    assert pairs == [(600, 601)]                  # only drugs the custom map or a 'Maps to' row can produce
    assert len(result["stcm_sha256"]) == 64
    again, _ = snapshot(spark, repo)
    assert again["status"] == "skipped"
    (repo / "config" / "mappings" / "stcm.csv").write_text(STCM_CSV.splitlines()[0] + "\n", encoding="utf-8")
    changed, _ = snapshot(spark, repo)            # a new custom map is a new snapshot
    assert changed["status"] == "written" and changed["rows"]["stcm"] == {"database": 0, "files": 0}
