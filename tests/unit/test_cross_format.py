"""Cross-format reconciliation (quality/cross_format.py): config validation against the real CDM DDL and decisions,
the matching, and a small end-to-end run on made-up rows (no real patient data)."""

from __future__ import annotations

import itertools
import re
from datetime import date, timedelta

import pytest
from pyspark.sql import functions as F

from omop_lakehouse.common.paths import repo_root
from omop_lakehouse.common.runlog import RunContext
from omop_lakehouse.omop import cdm_ddl, events
from omop_lakehouse.quality import cross_format as cf


def brute_force(cands):
    lefts = sorted({a for a, _, _ in cands})
    edges = {(a, b) for a, b, _ in cands}
    rights = sorted({b for _, b, _ in cands})

    def best(i, used):
        if i == len(lefts):
            return 0
        found = best(i + 1, used)
        for b in rights:
            if b not in used and (lefts[i], b) in edges:
                found = max(found, 1 + best(i + 1, used | {b}))
        return found
    return best(0, frozenset())


def test_match_pairs_around_a_greedy_trap():
    # a1-b1 has the fewest differences, but only a maximum matching pairs both rows
    assert cf.match([(1, 1, 0), (1, 2, 1), (2, 1, 1)]) == {1: 2, 2: 1}


def test_match_is_maximum_and_one_to_one():
    # every bipartite graph on 3 + 3 rows, with two ways of scoring the pairs
    cells = list(itertools.product(range(3), repeat=2))
    for mask, score in itertools.product(range(2 ** len(cells)), (lambda a, b: (a + b) % 3, lambda a, b: a * b % 2)):
        cands = [(a, b, score(a, b)) for i, (a, b) in enumerate(cells) if mask >> i & 1]
        chosen = cf.match(cands)
        assert len(set(chosen.values())) == len(chosen)
        assert set(chosen.items()) <= {(a, b) for a, b, _ in cands}
        assert len(chosen) == brute_force(cands)


def test_expand_macros():
    macros = {"plus_1h": "({y} = {x} + INTERVAL 1 HOUR)", "dst_gap": "(hour({x}) = 2)"}
    expanded = cf.expand("plus_1h(l.t, r.t) AND\n  dst_gap(l.t)", macros)
    assert expanded == "(r.t = l.t + INTERVAL 1 HOUR) AND (hour(l.t) = 2)"


def test_real_config_is_valid():
    cfg = cf.load_config()
    decisions = cf.decision_ids(repo_root() / cfg["decisions_from"])
    for side in ("left", "right"):
        columns = {t: [c.name for c in cdm_ddl.columns(cfg[side]["schema"], t)] for t in cfg["tables"]}
        assert cf.validate(cfg, columns, decisions) == []
    used = {c["origin"] for tc in cfg["tables"].values() for c in tc.get("causes") or []}
    assert used - cf.SPECIAL_ORIGINS <= decisions


def test_container_list_is_the_build_list():
    cause = next(c for c in cf.load_config()["tables"]["drug_exposure"]["causes"] if c["id"] == "label_of_container")
    assert tuple(re.findall(r"'([^']*)'", cause["when"])) == events.CONTAINERS


def test_validate_reports_problems():
    cfg = {"tables": {
        "era": {"key": "id", "derived_from": {"tables": ["events"], "by": ["person_id"]}, "origin": "derived"},
        "events": {"key": "id", "not_compared": {"nope": {"origin": "FH-X", "why": ""}},
                   "causes": [{"id": "c", "fields": ["id", "person_id", "v"], "when": "true", "origin": "FH-Y"}]}}}
    problems = cf.validate(cfg, {"era": ["id", "person_id"], "events": ["id", "person_id", "v"]}, {"FH-X"})
    assert any("must come earlier" in p for p in problems)
    assert any("'nope' is not a column" in p for p in problems)
    assert any("field 'id' is not a compared column" in p for p in problems)
    assert any("'FH-Y' is not a decision id" in p for p in problems)
    assert any("at least one anchor" in p for p in problems)


# --- end to end on made-up rows -------------------------------------------------------------------------------

def second_sunday_of_march(year: int) -> date:
    day = date(year, 3, 8)
    return day + timedelta(days=(6 - day.weekday()) % 7)


DST = second_sunday_of_march(2100)
MINI = {
    "left": {"schema": "a", "label": "CSV"}, "right": {"schema": "b", "label": "FHIR"},
    "macros": {"dst_gap": "(month({x}) = 3 AND dayofmonth({x}) BETWEEN 8 AND 14 AND dayofweek({x}) = 1 "
                          "AND hour({x}) = 2)", "plus_1h": "({y} = {x} + INTERVAL 1 HOUR)"},
    "tables": {
        "visit_occurrence": {
            "key": "visit_occurrence_id", "key_compared": True,
            "causes": [{"id": "no_ed", "fields": ["visit_concept_id", "visit_start_datetime"], "origin": "source",
                        "text": "no ED encounter",
                        "when": "l.visit_concept_id = 262 AND r.visit_concept_id = 9201 "
                                "AND r.visit_start_datetime > l.visit_start_datetime"}]},
        "events": {
            "key": "event_id",
            "causes": [
                {"id": "strength", "fields": ["label"], "origin": "source", "text": "label without strength",
                 "when": "startswith(l.label, concat(r.label, ' '))"},
                {"id": "not_in_map", "fields": ["concept_id"], "origin": "source", "text": "not in map",
                 "when": "l.concept_id <> 0 AND r.concept_id = 0"},
                {"id": "moved_visit", "fields": ["start"], "origin": "source", "text": "dated at the visit start",
                 "when": "l_visit_moved AND l.start = l_visit_start AND r.start = r_visit_start"},
                {"id": "dst", "fields": ["start"], "origin": "source", "text": "DST gap",
                 "when": "plus_1h(l.start, r.start) AND dst_gap(l.start)"}],
            "one_sided": [{"id": "code", "side": "left", "origin": "source", "text": "5-character code",
                           "when": "length(l.label) = 5"}]},
        "era": {"key": "era_id", "derived_from": {"tables": ["events"], "by": ["person_id"]}, "origin": "derived",
                "text": "built from events"},
    }}
VISITS = {
    "a": [(10, 1, 262, "2100-01-01 08:00:00"), (11, 1, 9201, "2100-02-01 10:00:00"),
          (12, 2, 9201, "2100-03-01 09:00:00")],
    "b": [(10, 1, 9201, "2100-01-01 10:00:00"), (11, 1, 9201, "2100-02-01 10:00:00"),
          (12, 2, 9201, "2100-03-01 09:00:00")],
}
T = "2100-02-01 12:00:00"
EVENTS = {
    "a": [(1, 1, 11, "Aspirin", 100, T),
          (2, 1, 11, "Docusate", 110, T), (3, 1, 11, "Docusate", 110, T), (4, 1, 11, "Docusate", 110, T),
          (5, 1, 11, "Heparin 5000 UNIT", 200, T), (6, 1, 11, "Heparin 1000 UNIT", 0, T),
          (7, 1, 11, "Insulin 100 UNIT/ML", 400, T),
          (8, 1, 10, "Ceftriaxone", 500, "2100-01-01 08:00:00"),
          (9, 2, 12, "Senna", 600, f"{DST} 02:30:00"),
          (20, 2, 12, "99223", 0, T),
          (21, 2, 12, "Morphine", 700, T)],
    "b": [(31, 1, 11, "Aspirin", 100, T),
          (32, 1, 11, "Docusate", 110, T), (33, 1, 11, "Docusate", 110, T),
          (35, 1, 11, "Heparin", 0, T), (36, 1, 11, "Heparin", 200, T),
          (37, 1, 11, "Insulin", 0, T),
          (38, 1, 10, "Ceftriaxone", 500, "2100-01-01 10:00:00"),
          (39, 2, 12, "Senna", 600, f"{DST} 03:30:00"),
          (41, 2, 12, "Morphine sulfate", 700, T)],
}
ERAS = {
    "a": [(1, 1, 100, date(2100, 2, 1)), (2, 1, 500, date(2100, 1, 1)), (3, 3, 800, date(2100, 4, 1))],
    "b": [(1, 1, 100, date(2100, 2, 1)), (2, 1, 500, date(2100, 1, 2)), (3, 3, 800, date(2100, 4, 2))],
}


@pytest.fixture(scope="module")
def frames(spark):
    def visits(rows):
        df = spark.createDataFrame(rows, "visit_occurrence_id int, person_id int, visit_concept_id int, "
                                         "visit_start_datetime string")
        return df.withColumn("visit_start_datetime", F.col("visit_start_datetime").cast("timestamp"))

    def evts(rows):
        df = spark.createDataFrame(rows, "event_id bigint, person_id int, visit_occurrence_id int, label string, "
                                         "concept_id int, start string")
        return df.withColumn("start", F.col("start").cast("timestamp"))

    def eras(rows):
        return spark.createDataFrame(rows, "era_id bigint, person_id int, concept_id int, start_date date")

    data = {}
    for schema in ("a", "b"):
        data[(schema, "visit_occurrence")] = visits(VISITS[schema])
        data[(schema, "events")] = evts(EVENTS[schema])
        data[(schema, "era")] = eras(ERAS[schema])
    return data


@pytest.fixture(scope="module")
def outcome(spark, frames, tmp_path_factory):
    run = RunContext("cross_format_test", log_dir=tmp_path_factory.mktemp("runs"))
    result, run = cf.run_reconcile(spark, MINI, lambda schema, table: frames[(schema, table)],
                                   decisions=set(), run=run)
    return {r["table"]: r for r in result["tables"]}, result, run


def test_visit_cause_and_identical_rows(outcome):
    tables, _, _ = outcome
    v = tables["visit_occurrence"]
    assert (v["identical"], v["paired"], v["unexplained"]) == (2, 1, {"left": 0, "right": 0})
    assert v["causes"] == {"no_ed": 1}


def test_event_rows_are_all_accounted_for(outcome):
    tables, _, _ = outcome
    e = tables["events"]
    # Aspirin and two Docusate copies are identical; the third Docusate copy has no partner (multiset)
    assert e["identical"] == 3
    assert e["paired"] == 5
    assert e["one_sided"] == {"code": 1}
    assert e["unexplained"] == {"left": 2, "right": 1}          # third Docusate, Morphine / Morphine sulfate
    assert e["combinations"] == {"strength": 2, "strength + not_in_map": 1, "moved_visit": 1, "dst": 1}


def test_derived_rows_follow_explained_inputs(outcome):
    tables, result, _ = outcome
    era = tables["era"]
    assert era["identical"] == 1
    assert era["derived"] == {"left": 1, "right": 1}             # person 1 has explained event differences
    assert era["unexplained"] == {"left": 1, "right": 1}         # person 3 has none
    assert result["status"] == "FAIL" and result["unexplained"] == 5


def test_profile_names_fields_only(outcome):
    tables, _, _ = outcome
    assert ("label", 1) in tables["events"]["profile"]


def test_evidence_has_counts_but_no_values(outcome, tmp_path):
    _, result, run = outcome
    inputs = {t: {"left": {"fingerprint": "f1"}, "right": {}} for t in MINI["tables"]}
    path = cf.write_evidence(MINI, result, run, config_text="x", inputs=inputs, path=tmp_path / "e.md")
    text = path.read_text(encoding="utf-8")
    assert "| Status | **FAIL** (5 unexplained rows in 3 tables) |" in text
    assert "| events | 11 | 9 | 3 | 5 | 1 | 0 | 0 | 0 | 2 | 1 |" in text
    for value in ("Docusate", "Heparin", "Morphine", "99223", "2100-"):
        assert value not in text


def test_a_clean_run_passes(spark, frames, tmp_path):
    cfg = {**MINI, "tables": {"visit_occurrence": MINI["tables"]["visit_occurrence"]}}
    result, _ = cf.run_reconcile(spark, cfg, lambda schema, table: frames[(schema, table)], decisions=set(),
                                 run=RunContext("cross_format_test", log_dir=tmp_path))
    assert result["status"] == "PASS"


def test_real_config_runs_on_empty_cdm_tables(spark, tmp_path):
    # every condition of the real config is parsed and resolved by Spark against the real CDM columns
    cfg = cf.load_config()

    def empty(schema, table):
        ddl = ", ".join(f"{c.name} {c.spark_type}" for c in cdm_ddl.columns(schema, table))
        return spark.createDataFrame([], ddl)

    result, _ = cf.run_reconcile(spark, cfg, empty, decisions=cf.decision_ids(repo_root() / cfg["decisions_from"]),
                                 run=RunContext("cross_format_test", log_dir=tmp_path))
    assert result["status"] == "PASS"
    assert [r["table"] for r in result["tables"]] == list(cfg["tables"])
