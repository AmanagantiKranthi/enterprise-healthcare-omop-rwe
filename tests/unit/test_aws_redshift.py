"""scripts/aws_redshift.py: official Redshift DDL handling, SQL splitting and rendering, manifests, gzip parts and the
aggregate comparison (no AWS or database calls)."""

from __future__ import annotations

import gzip
import importlib.util
import json
import re
import sys

import pytest

from omop_lakehouse.common.paths import repo_root


@pytest.fixture(scope="module")
def rs():
    spec = importlib.util.spec_from_file_location("aws_redshift", repo_root() / "scripts" / "aws_redshift.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules["aws_redshift"] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def official(rs):
    return rs.ddl()


def test_every_official_table_and_primary_key_is_parsed(official):
    tables, pks = official
    assert len(tables) == 39
    assert {"person", "measurement", "concept", "concept_ancestor", "vocabulary"} <= set(tables)
    assert set(pks) <= set(tables)
    assert "vocabulary" not in pks  # the official 5.4 file has no vocabulary key (project patch P-001 is PostgreSQL)
    assert pks["concept"].startswith("ALTER TABLE @cdmDatabaseSchema.concept ADD CONSTRAINT")


def test_columns_keep_ddl_order_and_byte_limits(rs, official):
    cols = rs.columns(official[0]["concept"])
    assert [c for c, _, _ in cols][:3] == ["concept_id", "concept_name", "domain_id"]
    assert dict((c, n) for c, _, n in cols)["concept_name"] == 255
    sig = [n for c, _, n in rs.columns(official[0]["drug_exposure"]) if c == "sig"]
    assert sig == [None]  # varchar(MAX)


def test_schema_substitution_keeps_the_official_text(rs, official):
    statement = rs.for_schema(official[0]["person"], "cdm_mimic")
    assert statement.startswith("CREATE TABLE cdm_mimic.person")
    assert "DISTKEY(person_id)" in statement
    assert "@cdmDatabaseSchema" not in statement
    with pytest.raises(ValueError):
        rs.for_schema(official[0]["person"], "cdm; drop")


def test_staging_table_only_for_float_columns(rs, official):
    tables = official[0]
    assert rs.stage_ddl(tables["person"], "stage_person") is None
    stage = rs.stage_ddl(tables["measurement"], "stage_measurement")
    assert stage.startswith("CREATE TEMPORARY TABLE stage_measurement (")
    assert "value_as_number NUMERIC(38,10) NULL" in stage
    assert not re.search(r"\bfloat\b", stage, re.I)
    assert "DISTKEY" not in stage
    assert [c for c, _, _ in rs.columns(stage)] == [c for c, _, _ in rs.columns(tables["measurement"])]


def test_split_sql_respects_strings_and_comments(rs):
    text = ("-- header; not a statement\nSELECT 'a;b' AS x; -- trailing\n"
            "COMMENT ON TABLE t IS 'it''s; fine';\n\nSELECT 2")
    assert rs.split_sql(text) == ["SELECT 'a;b' AS x", "COMMENT ON TABLE t IS 'it''s; fine'", "SELECT 2"]


def test_render_fails_on_unknown_parameters(rs):
    assert rs.render("SELECT @a FROM @b.t", {"a": "1", "b": "s"}) == "SELECT 1 FROM s.t"
    with pytest.raises(KeyError):
        rs.render("SELECT @missing", {})


def test_gold_sql_renders_to_redshift_statements(rs):
    params = {"cohort_id": "7", "cdm": "cdm_mimic", "results": "results", "mart": "t2dm_patient"}
    statements = rs.split_sql(rs.render(rs.GOLD_SQL.read_text(encoding="utf-8"), params))
    assert 10 < len(statements) <= 40  # a Data API batch takes at most 40 statements
    text = "\n".join(statements)
    assert "@" not in text
    for postgres_only in ("DISTINCT ON", "FILTER (", "ON COMMIT DROP", "CREATE INDEX", "work_mem", "VALUES ("):
        assert postgres_only not in text
    assert statements[-1].startswith("INSERT INTO gold.t2dm_patient")


def test_both_marts_have_the_compared_columns(rs):
    postgres = (repo_root() / "sql" / "gold" / "rwe_t2dm.sql").read_text(encoding="utf-8")
    redshift = rs.GOLD_SQL.read_text(encoding="utf-8")
    for column in rs.MART_COLUMNS:
        assert re.search(rf"^\s+{column}\s", postgres, re.M), column
        assert re.search(rf"^\s+{column}\s", redshift, re.M), column


def test_manifests(rs):
    text = json.loads(rs.text_manifest(["s3://b/k1", "s3://b/k2"]))
    assert text == {"entries": [{"url": "s3://b/k1", "mandatory": True}, {"url": "s3://b/k2", "mandatory": True}]}
    parquet = json.loads(rs.parquet_manifest([("s3://b/p.parquet", 123)]))
    assert parquet["entries"][0]["meta"] == {"content_length": 123}


def test_write_parts_repeats_the_header_and_is_reproducible(rs, tmp_path):
    source = tmp_path / "CONCEPT_ANCESTOR.csv"
    source.write_bytes(b"a\tb\n" + b"".join(f"{i}\t{i}\n".encode() for i in range(5)) + b"5\t5")
    parts = rs.write_parts(source, tmp_path / "out", part_lines=2)
    assert [n for _, n in parts] == [2, 2, 2]
    contents = [gzip.decompress(p.read_bytes()) for p, _ in parts]
    assert all(c.startswith(b"a\tb\n") for c in contents)
    assert contents[-1] == b"a\tb\n4\t4\n5\t5\n"  # a missing final newline is added
    first = [p.read_bytes() for p, _ in parts]
    assert [p.read_bytes() for p, _ in rs.write_parts(source, tmp_path / "out", part_lines=2)] == first


def test_write_parts_refuses_crlf(rs, tmp_path):
    source = tmp_path / "X.csv"
    source.write_bytes(b"a\tb\r\n1\t2\r\n")
    with pytest.raises(ValueError, match="CRLF"):
        rs.write_parts(source, tmp_path / "out")


def test_aggregate_sql_per_engine(rs):
    cols = {"index_date": "date", "died": "bool", "pct": "float"}
    pg = rs.aggregate_sql("postgresql", "gold.m", "cohort_definition_id = 1", "person_id", cols)
    red = rs.aggregate_sql("redshift", "gold.m", "cohort_definition_id = 1", "person_id", cols)
    assert "(index_date - DATE '1970-01-01')" in pg
    assert "DATEDIFF(day, DATE '1970-01-01', index_date)" in red
    assert "sum(person_id * pct::double precision)" in red
    assert len(rs.aggregate_labels(cols)) == 3 + 3 * len(cols)


def test_same_compares_numbers_from_both_engines(rs):
    assert rs.same(12345, "12345", "int")
    assert not rs.same(12345, "12346", "int")
    assert rs.same(1234.5000000001, "1234.5", "float")
    assert not rs.same(1234.6, "1234.5", "float")
    assert rs.same(None, "\\N", "int")
    assert not rs.same(None, "0", "int")
    assert rs.same(True, "1", "int")
