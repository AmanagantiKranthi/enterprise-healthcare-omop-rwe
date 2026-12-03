"""Week 4 event tables on the synthetic fixture (no real patient data): routing by domain (D6), targets without a
table (D7), the lab visit window (M-2), operators (M-3), units (M-4), the drug label fallback (DR-1), drug end dates,
quantities, admission facts (OB-1..OB-4), deaths (DT-1..DT-3) and eras (CE-1, DE-1)."""

from __future__ import annotations

from datetime import date

import pytest
from pyspark.sql import functions as F

from omop_lakehouse.common.specs import load_spec
from omop_lakehouse.omop import build, events, transforms

SOURCE = "mimic_iv_demo"
SILVER = ("patients", "admissions", "diagnoses_icd", "labevents", "prescriptions", "pharmacy", "procedures_icd",
          "hcpcsevents", "drgcodes")
VOCAB = ("concept_source", "maps_to", "concept_unit", "stcm", "stcm_target", "drug_ingredient")


@pytest.fixture(scope="module")
def mapped(silver):
    specs = {t: load_spec(SOURCE, t) for t in ("measurement", "observation", "drug_exposure")}
    rules = {e["name"]: e for e in build.coverage(SOURCE)["entries"]}
    df = events.all_events({t: silver[t] for t in SILVER}, {t: silver[t] for t in VOCAB}, specs, rules).cache()
    yield df
    df.unpersist()                       # cached plans slow down every later query of the session


def table(mapped, name):
    return getattr(transforms, name)(mapped, load_spec(SOURCE, name))


def by(df, key):
    return {r[key]: r for r in df.collect()}


def test_routing_by_domain_and_targets_without_a_table(mapped):
    matrix = {(r["source"], r["domain"]): r["count"] for r in mapped.groupBy("source", "domain").count().collect()}
    assert matrix[("procedures_icd", "Drug")] == 1 and matrix[("hcpcsevents", "Observation")] == 1
    assert matrix[("labevents", "Observation")] == 1 and matrix[("prescriptions", "Device")] == 1
    assert matrix[("diagnoses_icd", "Observation")] == 2
    drugs = table(mapped, "drug_exposure")
    assert drugs.where(F.col("drug_concept_id") == 932).count() == 0          # the Device target is not written


def test_labs_visit_window_operator_and_units(mapped):
    m = by(table(mapped, "measurement").withColumn("src", F.col("value_source_value")), "src")
    assert (m["<0.5"]["visit_occurrence_id"], m["<0.5"]["operator_concept_id"], m["<0.5"]["unit_concept_id"]) == \
        (10, 4171756, 410)                                                   # window visit, '<', exact UCUM
    assert (m["135"]["unit_concept_id"], m["135"]["operator_concept_id"]) == (400, None)    # custom unit map
    assert (m["abc"]["visit_occurrence_id"], m["abc"]["measurement_concept_id"], m["abc"]["unit_concept_id"]) == \
        (None, 0, None)                                                      # outpatient, unmapped item, no unit
    assert m["1.5"]["visit_occurrence_id"] == 20 and m["135"]["measurement_type_concept_id"] == 32856
    o = table(mapped, "observation").where(F.col("observation_source_value") == "50002").first()
    got = (o["observation_concept_id"], o["unit_source_value"], o["observation_type_concept_id"])
    assert got == (301, "xyz", 32856)


def test_drugs_ndc_label_fallback_end_dates_and_quantity(mapped):
    d = table(mapped, "drug_exposure").collect()
    heparin = next(r for r in d if r["drug_source_value"] == "Heparin 5000 UNIT")
    assert (heparin["drug_concept_id"], heparin["drug_source_concept_id"], heparin["quantity"]) == (501, 0, None)
    assert heparin["drug_exposure_end_datetime"] == heparin["drug_exposure_start_datetime"]   # stop before start
    insulin = next(r for r in d if r["drug_source_value"] == "11111111111")                   # NDC without a map
    assert (insulin["drug_concept_id"], insulin["drug_source_concept_id"], insulin["route_concept_id"]) == (500, 132, 0)
    assert sorted(r["drug_concept_id"] for r in d if r["drug_source_value"] == "00002751001") == [930, 930, 930,
                                                                                                    931, 931, 931]
    mystery = next(r for r in d if r["drug_source_value"] == "Mystery")
    assert (mystery["drug_concept_id"], mystery["route_concept_id"], mystery["drug_type_concept_id"]) == (0, 600, 32838)
    routed = next(r for r in d if r["drug_source_value"] == "9918")
    got = (routed["drug_concept_id"], routed["drug_type_concept_id"], routed["visit_occurrence_id"])
    assert got == (913, 32821, 10)


def test_admission_facts_and_drg(mapped):
    o = table(mapped, "observation").collect()
    facts = sorted((r["visit_occurrence_id"], r["observation_source_value"], r["value_as_concept_id"])
                   for r in o if r["observation_type_concept_id"] == 32817)
    assert facts == [(10, "Insurance", 700), (10, "Language", 703), (10, "Marital status", 702),
                     (11, "Insurance", 0), (11, "Language", 0),             # 'Other' and '?' have no map: 0
                     (20, "Insurance", 701), (20, "Language", 703), (20, "Marital status", 0)]
    drg = {r["observation_source_value"]: r["value_as_concept_id"] for r in o if r["observation_concept_id"] == 4296248}
    assert drg == {"HCFA:291": 704, "APR:194": 0, "HCFA:999": None}


def test_ids_follow_the_ev1_order(mapped):
    p = table(mapped, "procedure_occurrence").orderBy("procedure_occurrence_id").collect()
    assert [r["procedure_source_value"] for r in p] == ["9904", "0DTJ4ZZ", "XXXXXXX", "99223"]


def test_death_in_hospital_and_state_record(silver):
    d = by(transforms.death(silver["patients"], silver["admissions"], load_spec(SOURCE, "death")), "person_id")
    assert (d[2]["death_date"], d[2]["death_type_concept_id"]) == (date(2160, 6, 3), 32817)
    assert d[2]["death_datetime"] is not None
    got = (d[3]["death_date"], d[3]["death_datetime"], d[3]["death_type_concept_id"])
    assert got == (date(2171, 1, 1), None, 32815)


def test_drug_eras_merge_within_30_days_and_count_gaps(mapped, silver):
    eras = transforms.drug_era(table(mapped, "drug_exposure"), silver["drug_ingredient"]).collect()
    metformin = sorted((r["drug_era_start_date"], r["drug_era_end_date"], r["drug_exposure_count"], r["gap_days"])
                       for r in eras if r["drug_concept_id"] == 1001)
    assert metformin == [(date(2150, 1, 5), date(2150, 1, 26), 4, 18), (date(2150, 3, 1), date(2150, 3, 2), 2, 0)]
    assert len(eras) == 5


def test_condition_eras(silver):
    conditions, _ = transforms.condition_occurrence(
        silver["diagnoses_icd"], silver["admissions"], silver["concept_source"], silver["maps_to"],
        load_spec(SOURCE, "condition_occurrence"), build.matching_rule(SOURCE, "condition_occurrence"))
    eras = transforms.condition_era(conditions).collect()
    assert sorted((r["condition_concept_id"], r["condition_occurrence_count"]) for r in eras) == \
        [(900, 1), (902, 1), (903, 1), (904, 1)]


def test_islands_merge_overlaps_and_gaps(spark):
    spans = [(date(2020, 1, 1), date(2020, 1, 10)), (date(2020, 1, 5), date(2020, 1, 6)),
             (date(2020, 2, 9), date(2020, 2, 9)), (date(2020, 3, 11), date(2020, 3, 12))]
    rows = spark.createDataFrame([(1, 7, s, e) for s, e in spans], "person_id int, _c int, _s date, _e date")
    groups = sorted(r["_grp"] for r in transforms.islands(rows, ["person_id", "_c"], 30).collect())
    assert groups == [1, 1, 1, 2]       # Feb 9 is 30 days after Jan 10 (kept); Mar 11 is 31 days after Feb 9 (new)
