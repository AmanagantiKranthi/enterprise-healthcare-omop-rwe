"""scripts/rwe_t2dm.py: small-count protection, and the concept ids shared with sql/gold/rwe_t2dm.sql."""

from __future__ import annotations

import importlib.util
import re

import pytest

from omop_lakehouse.common.paths import repo_root


@pytest.fixture(scope="module")
def rwe():
    spec = importlib.util.spec_from_file_location("rwe_t2dm", repo_root() / "scripts" / "rwe_t2dm.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_single_small_cell_hides_a_second_cell(rwe):
    shown = rwe.masked_distribution({"None": 20, "1": 0, "2 or more": 3})
    assert shown == {"None": "hidden", "1": "0", "2 or more": "<5"}


def test_two_small_cells_need_no_second_suppression(rwe):
    shown = rwe.masked_distribution({"a": 2, "b": 3, "c": 20})
    assert shown == {"a": "<5", "b": "<5", "c": "20"}


def test_no_small_cell_shows_everything(rwe):
    assert rwe.masked_distribution({"F": 18, "M": 7, "Other": 0}) == {"F": "18", "M": "7", "Other": "0"}


def test_count_is_hidden_when_the_rest_of_the_cohort_is_small(rwe):
    assert rwe.masked_of_total(26, 29) == "hidden"  # 29 - 26 = 3 would be revealed
    assert rwe.masked_of_total(29, 29) == "29"
    assert rwe.masked_of_total(20, 29) == "20"
    assert rwe.masked_of_total(3, 29) == "<5"
    assert rwe.masked_of_total(0, 29) == "0"


def test_share_is_not_shown_for_small_counts_or_totals(rwe):
    assert rwe.share(3, 40) == "-"
    assert rwe.share(10, 4) == "-"
    assert rwe.share(0, 40) == "0.0%"
    assert rwe.share(10, 40) == "25.0%"


def test_literal_doubles_quotes(rwe):
    assert rwe.literal("T2DM: it's") == "'T2DM: it''s'"


def test_gold_sql_uses_the_checked_concept_ids(rwe):
    sql = (repo_root() / "sql" / "gold" / "rwe_t2dm.sql").read_text(encoding="utf-8")
    for code, concept_id in rwe.ATC.items():
        assert f"('{code}', {concept_id})" in sql, code
    hba1c_list = re.search(r"measurement_concept_id IN \(([0-9, ]+)\)", sql).group(1)
    assert {int(x) for x in hba1c_list.split(",")} == set(rwe.HBA1C.values())
    assert sql.count(":cohort_id") >= 3  # psql variable set by step_build


def test_every_medication_flag_is_reported(rwe):
    sql = (repo_root() / "sql" / "gold" / "rwe_t2dm.sql").read_text(encoding="utf-8")
    flags = set(re.findall(r"^\s+(rx_[a-z0-9_]+)\s+boolean", sql, flags=re.MULTILINE))
    assert flags == {column for column, _ in rwe.RX}
