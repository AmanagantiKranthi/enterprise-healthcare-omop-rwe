"""Golden test evaluation (omop_lakehouse.quality.golden_cms): differences fail unless explained."""

from __future__ import annotations

from datetime import date

import pytest

from omop_lakehouse.quality import golden_cms


def test_unexplained_difference_fails_and_explained_passes(tmp_path, monkeypatch):
    monkeypatch.setenv("OMOP_REPO_ROOT", str(tmp_path))
    result = {"visit dates": ({("P1", "2008-01-01", "2008-01-01")}, {("P1", "2008-01-01", "2008-01-01"),
                                                                    ("P1", "2008-02-01", "2008-02-03")}),
              "common facts": 3}
    ok, lines = golden_cms.evaluate(result)
    assert not ok and any("not explained" in line for line in lines)
    (tmp_path / "config" / "quality").mkdir(parents=True)
    (tmp_path / "config" / "quality" / "golden_etl_cms_de0.yaml").write_text(
        "differences:\n  visit dates:\n    - {side: ours, row: [P1, '2008-02-01', '2008-02-03'], why: a reason}\n")
    ok, lines = golden_cms.evaluate(result)
    assert ok and any("a reason" in line for line in lines)


def test_changed_lines_label_the_likely_reason():
    changed = [("P1", "2008-04-04", "99282", "procedure_occurrence", "procedure_occurrence", "2514434", "0"),
               ("P2", "2008-08-28", "78052", "observation", "condition_occurrence", "436962", "436962"),
               ("P1", "2009-02-08", "4254", "condition_occurrence", "condition_occurrence", "321319", "4232495")]
    lines = golden_cms.changed_lines(changed)
    assert "CPT-4 is not loaded" in lines[4]
    assert "observation / condition_occurrence" in lines[5] and "target domain differs" in lines[5]
    assert "newer vocabulary" in lines[6]
    assert golden_cms.changed_lines([]) == []


# --- the whole comparison on a tiny synthetic fixture (Spark) ---------------------------------------------------------

EVENT_COLUMNS = {t: (d, s, c) for t, d, s, c in golden_cms.EVENTS}


def _csv(path, header, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join([header, *(",".join(map(str, r)) for r in rows)]) + "\n", encoding="utf-8")


def _golden_repo(spark, root, explained):
    """Expected output (ETL-CMS style CSVs keyed by the beneficiary ID) and our CDM (Parquet keyed by person_id)."""
    exp = root / golden_cms.EXPECTED
    # two headers carry a stray space, as in the real ETL-CMS files
    _csv(exp / "person.csv", "person_id,person_source_value, year_of_birth,month_of_birth,day_of_birth,"
         "gender_concept_id,race_concept_id,ethnicity_concept_id", [(1, "P1", 1943, 7, 1, 8507, 8527, 38003564)])
    _csv(exp / "observation_period.csv", "person_id,observation_period_start_date,observation_period_end_date",
         [("P1", "2008-01-01", "2010-12-31")])
    _csv(exp / "visit_occurrence.csv", "person_id,visit_start_date,visit_end_date",
         [("P1", "2009-01-01", "2009-01-01"), ("P1", "2009-05-05", "2009-05-06")])        # the second: expected only
    _csv(exp / "death.csv", "person_id,death_date", [("P1", "2010-12-31")])
    facts = {"condition_occurrence": [("P1", "2009-01-01", "4019", 320128), ("P1", "2009-03-01", "V700", 4086181)],
             "procedure_occurrence": [("P1", "2009-02-01", "99213", 2414397)]}
    for table, (date_col, source_col, concept_col) in EVENT_COLUMNS.items():
        _csv(exp / f"{table}.csv", f"person_id,{date_col}, {source_col},{concept_col}", facts.get(table, []))

    def write(table, rows, schema):
        spark.createDataFrame(rows, schema).write.mode("overwrite").parquet(
            str(root / "data" / "omop" / "cdm_test" / table))

    write("person", [(7, "P1", 1943, 7, 1, 8507, 8527, 38003564)],
          "person_id int, person_source_value string, year_of_birth int, month_of_birth int, day_of_birth int, "
          "gender_concept_id int, race_concept_id int, ethnicity_concept_id int")
    write("observation_period", [(7, date(2008, 1, 1), date(2010, 12, 31))],
          "person_id int, observation_period_start_date date, observation_period_end_date date")
    write("visit_occurrence", [(7, date(2009, 1, 1), date(2009, 1, 1))],
          "person_id int, visit_start_date date, visit_end_date date")
    write("death", [(7, date(2010, 12, 31))], "person_id int, death_date date")
    ours = {"condition_occurrence": [(7, date(2009, 1, 1), "4019", 320128)],          # same table, same concept
            "procedure_occurrence": [(7, date(2009, 2, 1), "99213", 0)],              # CPT-4 not loaded: concept 0
            "observation": [(7, date(2009, 3, 1), "V700", 4086181)]}                  # another domain
    for table, (date_col, source_col, concept_col) in EVENT_COLUMNS.items():
        write(table, ours.get(table, []),
              f"person_id int, {date_col} date, {source_col} string, {concept_col} int")

    (root / "config" / "quality").mkdir(parents=True, exist_ok=True)
    notes = ("differences:\n  visit dates:\n    - {side: expected, row: [P1, '2009-05-05', '2009-05-06'], "
             "why: an expected-only visit}\n") if explained else "differences: {}\n"
    (root / golden_cms.EXPLAINED).write_text(notes, encoding="utf-8")
    (root / "docs" / "evidence").mkdir(parents=True, exist_ok=True)


@pytest.fixture
def no_stop(spark, monkeypatch):
    """main() stops its Spark session; keep the shared test session alive."""
    monkeypatch.setattr(golden_cms, "get_spark", lambda *args, **kwargs: spark)
    monkeypatch.setattr(type(spark), "stop", lambda self: None)
    return spark


def test_compare_matches_persons_periods_and_facts(spark, tmp_path, monkeypatch):
    monkeypatch.setenv("OMOP_REPO_ROOT", str(tmp_path))
    _golden_repo(spark, tmp_path, explained=True)
    result = golden_cms.compare(spark, "cdm_test")
    for name in ("person", "observation_period", "death", "event facts (person, date, code)"):
        expected, ours = result[name]
        assert expected == ours, name
    expected, ours = result["visit dates"]
    assert expected - ours == {("P1", "2009-05-05", "2009-05-06")} and not ours - expected
    assert (result["common facts"], result["same table"], result["same concept"]) == (3, 2, 2)
    assert sorted(result["changed facts"]) == [
        ("P1", "2009-02-01", "99213", "procedure_occurrence", "procedure_occurrence", "2414397", "0"),
        ("P1", "2009-03-01", "V700", "condition_occurrence", "observation", "4086181", "4086181")]


def test_main_writes_the_evidence_and_fails_on_an_unexplained_difference(no_stop, tmp_path, monkeypatch):
    monkeypatch.setenv("OMOP_REPO_ROOT", str(tmp_path))
    evidence = tmp_path / "docs" / "evidence" / "golden_etl_cms_de0.md"

    _golden_repo(no_stop, tmp_path, explained=True)
    assert golden_cms.main(["--schema", "cdm_test"]) == 0
    text = evidence.read_text(encoding="utf-8")
    assert "Status: **PASS**" in text
    assert "the same CDM table: 2 of 3; the same concept_id: 2 of 3" in text
    assert "an expected-only visit" in text and "CPT-4 is not loaded" in text and "target domain differs" in text

    (tmp_path / golden_cms.EXPLAINED).write_text("differences: {}\n", encoding="utf-8")
    assert golden_cms.main(["--schema", "cdm_test"]) == 1
    text = evidence.read_text(encoding="utf-8")
    assert "Status: **FAIL**" in text and "### visit dates: **FAIL**" in text and "**not explained**" in text
