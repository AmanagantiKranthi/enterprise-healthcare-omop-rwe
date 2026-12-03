"""Reconciliation of an OMOP CDM built by this project against its source (config/quality/reconciliation.yaml).

Usage (Spark container):
    python3.11 -m omop_lakehouse.quality.reconcile --source mimic_iv_demo

Checks, each a number compared with its expected value:
  1. Expected values from earlier, independent evidence (Week 1 row counts, Week 2 mapping-rate projection).
  2. A second implementation in SQL, run inside PostgreSQL on the staging schema (landing files loaded with COPY,
     all TEXT), the vocabulary tables and the reviewed custom map (copied into the staging schema as
     source_to_concept_map before the checks), compared with the CDM row by row (EXCEPT ALL both ways): IDs, values,
     dates, concept mapping, routing by domain and the C-1/EV-1 ID orders; the eras and the observation periods are
     recomputed in SQL from the CDM event tables. The SQL is portable except for three dialect items (DIALECTS), so
     the unit tests run it in Spark SQL.
  3. Copies and reruns: PostgreSQL content = Parquet content = the fingerprint recorded at build time, and every
     rebuild from the same inputs with the same code gave the same tables (data/_runs/ manifests).
Evidence (counts only): docs/evidence/reconciliation_<source>.md.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import DataFrame, SparkSession

from omop_lakehouse.common import jdbc
from omop_lakehouse.common.paths import layer_path, repo_root, runs_dir
from omop_lakehouse.common.runlog import RunContext, utc_now
from omop_lakehouse.common.spark import get_spark
from omop_lakehouse.omop import build, cdm_ddl

SqlReader = Callable[[str], DataFrame]
TableReader = Callable[[str, str], DataFrame]
TableWriter = Callable[[DataFrame, str, str], None]

DIALECTS = {
    "postgresql": {"days": "({a} - {b})", "match": "{x} ~ '{p}'", "bytes": ' COLLATE "C"', "num": "double precision",
                   "text": "text"},
    "spark": {"days": "datediff({a}, {b})", "match": "{x} RLIKE '{p}'", "bytes": "", "num": "double",
              "text": "string"},
}
STCM_TABLE = "source_to_concept_map"
CONTAINERS = ("'Bag', 'Vial', 'Syringe', 'Syringe.', 'Syringe (Neonatal)', 'Syringe (Chemo)', 'Soln', 'Soln.', "
              "'Sodium Chloride 0.9%  Flush'")

DESCRIPTIONS = {
    "person_ids_differ": "person_id set vs staging patients.subject_id (both directions)",
    "person_values_differ": "year of birth, gender, source values, first-admission race vs staging",
    "visit_ids_differ": "visit_occurrence_id set vs staging admissions.hadm_id (both directions)",
    "visit_values_differ": "person, start/end date and time, visit class, source value, preceding visit vs staging",
    "condition_rows_differ": "every condition row recomputed in SQL (mapping, dates, status, type, C-1 ID order)",
    "observation_periods_differ": "first/last event date per person over the CDM event tables (O-4), id, type 32828",
    "procedure_rows_differ": "every procedure row recomputed in SQL (routing, mapping, dates, type, EV-1 ID order)",
    "measurement_rows_differ": "every measurement row recomputed in SQL (lab map, visit window, operator, units)",
    "observation_rows_differ": "every observation row recomputed in SQL (admission facts, DRG, routed rows)",
    "drug_rows_differ": "every drug row recomputed in SQL (NDC, label fallback, end date, quantity, route)",
    "death_rows_differ": "every death row recomputed in SQL from patients.dod and admissions.deathtime",
    "condition_era_rows_differ": "condition eras recomputed in SQL from CONDITION_OCCURRENCE (30-day window)",
    "drug_era_rows_differ": "drug eras recomputed in SQL from DRUG_EXPOSURE and concept_ancestor (30-day window)",
    "cdm_source_vocabulary_differs": "cdm_source.vocabulary_version vs vocabulary 'None' row",
}


def load_config(source: str) -> dict[str, Any]:
    config = yaml.safe_load((repo_root() / "config" / "quality" / "reconciliation.yaml").read_text(encoding="utf-8"))
    cfg = config["sources"][source]
    for key in ("cdm_schema", "staging_schema", "vocab_schema"):
        jdbc.check_identifier(cfg[key])
    return cfg


def queries(cdm: str, stg: str, voc: str, dialect: str = "postgresql") -> dict[str, str]:
    """One SQL statement per check, each returning one row with column n."""
    cdm, stg, voc = (jdbc.check_identifier(name) for name in (cdm, stg, voc))
    start = "LEAST(CAST(NULLIF(a.edregtime, '') AS timestamp), CAST(a.admittime AS timestamp))"
    end = "CAST(NULLIF(a.dischtime, '') AS timestamp)"
    mapping = f"""
WITH src AS (
  SELECT d.hadm_id, CAST(d.subject_id AS int) AS person_id, d.seq_num, d.icd_code, d.icd_version,
         c.concept_id AS source_concept_id
  FROM {stg}.diagnoses_icd d
  LEFT JOIN {voc}.concept c
    ON c.vocabulary_id = CASE d.icd_version WHEN '9' THEN 'ICD9CM' WHEN '10' THEN 'ICD10CM' END
   AND REPLACE(c.concept_code, '.', '') = TRIM(d.icd_code)),
maps AS (
  SELECT r.concept_id_1, t.concept_id AS target_id, t.domain_id
  FROM {voc}.concept_relationship r JOIN {voc}.concept t ON t.concept_id = r.concept_id_2
  WHERE r.relationship_id = 'Maps to' AND r.invalid_reason IS NULL AND t.standard_concept = 'S'
    AND t.invalid_reason IS NULL)"""
    count = {t: f"SELECT count(*) AS n FROM {cdm}.{t}" for t in build.TABLES}
    return {
        **{f"rows_{t}": sql for t, sql in count.items()},
        "condition_concept_0": f"SELECT count(*) AS n FROM {cdm}.condition_occurrence WHERE condition_concept_id = 0",
        "source_diagnoses": f"SELECT count(*) AS n FROM {stg}.diagnoses_icd",
        "visits_er_and_inpatient": f"SELECT count(*) AS n FROM {cdm}.visit_occurrence WHERE visit_concept_id = 262",
        "routed_other_domains": f"""{mapping}
SELECT count(*) AS n FROM src s JOIN maps m ON m.concept_id_1 = s.source_concept_id WHERE m.domain_id <> 'Condition'""",
        "extra_one_to_many": f"""{mapping}
SELECT (SELECT count(*) FROM src s LEFT JOIN maps m ON m.concept_id_1 = s.source_concept_id)
     - (SELECT count(*) FROM src) AS n""",
        "person_ids_differ": f"""
SELECT (SELECT count(*) FROM (SELECT person_id FROM {cdm}.person
                              EXCEPT SELECT CAST(subject_id AS int) FROM {stg}.patients) x)
     + (SELECT count(*) FROM (SELECT CAST(subject_id AS int) FROM {stg}.patients
                              EXCEPT SELECT person_id FROM {cdm}.person) y) AS n""",
        "person_values_differ": f"""
WITH f AS (
  SELECT a.subject_id, a.race,
         ROW_NUMBER() OVER (PARTITION BY a.subject_id ORDER BY CAST(a.admittime AS timestamp),
                            CAST(a.hadm_id AS int)) AS k
  FROM {stg}.admissions a)
SELECT count(*) AS n
FROM {stg}.patients s
JOIN {cdm}.person p ON p.person_id = CAST(s.subject_id AS int)
LEFT JOIN f ON f.subject_id = s.subject_id AND f.k = 1
WHERE p.year_of_birth <> CAST(s.anchor_year AS int) - CAST(s.anchor_age AS int)
   OR p.gender_concept_id <> CASE s.gender WHEN 'F' THEN 8532 WHEN 'M' THEN 8507 ELSE 0 END
   OR p.gender_source_value IS DISTINCT FROM s.gender
   OR p.person_source_value <> s.subject_id
   OR p.race_source_value IS DISTINCT FROM f.race""",
        "visit_ids_differ": f"""
SELECT (SELECT count(*) FROM (SELECT visit_occurrence_id FROM {cdm}.visit_occurrence
                              EXCEPT SELECT CAST(hadm_id AS int) FROM {stg}.admissions) x)
     + (SELECT count(*) FROM (SELECT CAST(hadm_id AS int) FROM {stg}.admissions
                              EXCEPT SELECT visit_occurrence_id FROM {cdm}.visit_occurrence) y) AS n""",
        "visit_values_differ": f"""
WITH p AS (
  SELECT CAST(a.hadm_id AS int) AS id,
         LAG(CAST(a.hadm_id AS int)) OVER (PARTITION BY a.subject_id ORDER BY {start}, CAST(a.hadm_id AS int)) AS prev
  FROM {stg}.admissions a)
SELECT count(*) AS n
FROM {stg}.admissions a
JOIN {cdm}.visit_occurrence v ON v.visit_occurrence_id = CAST(a.hadm_id AS int)
JOIN p ON p.id = v.visit_occurrence_id
WHERE v.person_id <> CAST(a.subject_id AS int)
   OR v.visit_start_datetime IS DISTINCT FROM {start}
   OR v.visit_start_date IS DISTINCT FROM CAST({start} AS date)
   OR v.visit_end_datetime IS DISTINCT FROM {end}
   OR v.visit_end_date IS DISTINCT FROM CAST({end} AS date)
   OR v.visit_concept_id <> CASE WHEN NULLIF(a.edregtime, '') IS NULL THEN 9201 ELSE 262 END
   OR v.visit_source_value IS DISTINCT FROM a.admission_type
   OR v.preceding_visit_occurrence_id IS DISTINCT FROM p.prev""",
        "condition_rows_differ": f"""{mapping},
expected AS (
  SELECT ROW_NUMBER() OVER (ORDER BY CAST(s.hadm_id AS int), CAST(s.seq_num AS int), CAST(s.icd_version AS int),
                            s.icd_code, COALESCE(m.target_id, 0)) AS id,
         s.person_id, CAST(s.hadm_id AS int) AS visit_id, s.seq_num, s.icd_code,
         COALESCE(s.source_concept_id, 0) AS source_concept_id, COALESCE(m.target_id, 0) AS concept_id,
         CASE WHEN s.seq_num = '1' THEN 32902 ELSE 32908 END AS status_id, 32821 AS type_id,
         CAST({start} AS date) AS start_date, CAST({end} AS date) AS end_date
  FROM src s
  JOIN {stg}.admissions a ON a.hadm_id = s.hadm_id
  LEFT JOIN maps m ON m.concept_id_1 = s.source_concept_id
  WHERE m.target_id IS NULL OR m.domain_id = 'Condition'),
actual AS (
  SELECT condition_occurrence_id AS id, person_id, visit_occurrence_id AS visit_id,
         condition_status_source_value AS seq_num, condition_source_value AS icd_code,
         condition_source_concept_id AS source_concept_id, condition_concept_id AS concept_id,
         condition_status_concept_id AS status_id, condition_type_concept_id AS type_id,
         condition_start_date AS start_date, condition_end_date AS end_date
  FROM {cdm}.condition_occurrence)
SELECT (SELECT count(*) FROM (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) x)
     + (SELECT count(*) FROM (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) y) AS n""",
        "observation_periods_differ": f"""
WITH ev AS (
  SELECT person_id, visit_start_date AS s, COALESCE(visit_end_date, visit_start_date) AS e FROM {cdm}.visit_occurrence
  UNION ALL SELECT person_id, condition_start_date, COALESCE(condition_end_date, condition_start_date)
            FROM {cdm}.condition_occurrence
  UNION ALL SELECT person_id, procedure_date, COALESCE(procedure_end_date, procedure_date)
            FROM {cdm}.procedure_occurrence
  UNION ALL SELECT person_id, measurement_date, measurement_date FROM {cdm}.measurement
  UNION ALL SELECT person_id, observation_date, observation_date FROM {cdm}.observation
  UNION ALL SELECT person_id, drug_exposure_start_date, COALESCE(drug_exposure_end_date, drug_exposure_start_date)
            FROM {cdm}.drug_exposure),
p AS (SELECT person_id, MIN(s) AS start_date, MAX(e) AS end_date FROM ev GROUP BY person_id),
op AS (
  SELECT person_id, observation_period_start_date AS start_date, observation_period_end_date AS end_date
  FROM {cdm}.observation_period)
SELECT (SELECT count(*) FROM (SELECT * FROM p EXCEPT ALL SELECT * FROM op) x)
     + (SELECT count(*) FROM (SELECT * FROM op EXCEPT ALL SELECT * FROM p) y)
     + (SELECT count(*) FROM {cdm}.observation_period
        WHERE observation_period_id <> person_id OR period_type_concept_id <> 32828) AS n""",
        "cdm_source_vocabulary_differs": f"""
SELECT count(*) AS n FROM {cdm}.cdm_source
WHERE vocabulary_version IS DISTINCT FROM (SELECT vocabulary_version FROM {voc}.vocabulary
                                           WHERE vocabulary_id = 'None')""",
        **event_queries(cdm, stg, voc, DIALECTS[dialect]),
    }


def event_queries(cdm: str, stg: str, voc: str, d: dict[str, str]) -> dict[str, str]:
    """Week 4 tables, recomputed from staging + vocabulary + custom map (the spec rules restated on purpose)."""
    num, txt, byte = d["num"], d["text"], d["bytes"]

    def match(x: str, pattern: str) -> str:
        return d["match"].format(x=x, p=pattern)

    def days(a: str, b: str) -> str:
        return d["days"].format(a=a, b=b)

    start = "LEAST(CAST(NULLIF(a.edregtime, '') AS timestamp), CAST(a.admittime AS timestamp))"
    stcm = f"{stg}.{STCM_TABLE}"

    def nulls(**cols: str) -> str:
        """The event columns a source does not have, as typed NULLs (UNION ALL needs the same types)."""
        typed = {"value_as_number": num, "value_as_string": txt, "value_as_concept_id": "int",
                 "value_source_value": txt, "operator_concept_id": "int", "unit_concept_id": "int",
                 "unit_source_value": txt, "range_low": num, "range_high": num, "quantity": num,
                 "route_concept_id": "int", "route_source_value": txt, "dose_unit_source_value": txt}
        return ", ".join(cols.get(c, f"CAST(NULL AS {t})") + f" AS {c}" for c, t in typed.items())

    billing = f"""
maps AS (
  SELECT r.concept_id_1, t.concept_id AS target_id, t.domain_id
  FROM {voc}.concept_relationship r JOIN {voc}.concept t ON t.concept_id = r.concept_id_2
  WHERE r.relationship_id = 'Maps to' AND r.invalid_reason IS NULL AND t.standard_concept = 'S'
    AND t.invalid_reason IS NULL),
bill AS (
  SELECT 1 AS rank, CAST(x.hadm_id AS bigint) AS k1, CAST(x.seq_num AS bigint) AS k2,
         x.icd_version || ':' || x.icd_code AS k3, 'Condition' AS home, x.icd_code AS source_value,
         c.concept_id AS source_concept_id, CAST(x.subject_id AS int) AS person_id, CAST(x.hadm_id AS int) AS visit_id,
         {start} AS start_dt, CAST(NULLIF(a.dischtime, '') AS timestamp) AS end_dt
  FROM {stg}.diagnoses_icd x
  JOIN {stg}.admissions a ON a.hadm_id = x.hadm_id
  LEFT JOIN {voc}.concept c
    ON c.vocabulary_id = CASE x.icd_version WHEN '9' THEN 'ICD9CM' WHEN '10' THEN 'ICD10CM' END
   AND REPLACE(c.concept_code, '.', '') = TRIM(x.icd_code)
  UNION ALL
  SELECT 2, CAST(x.hadm_id AS bigint), CAST(x.seq_num AS bigint), x.icd_version || ':' || x.icd_code, 'Procedure',
         x.icd_code, c.concept_id, CAST(x.subject_id AS int), CAST(x.hadm_id AS int),
         CAST(CAST(x.chartdate AS date) AS timestamp), CAST(NULL AS timestamp)
  FROM {stg}.procedures_icd x
  LEFT JOIN {voc}.concept c
    ON c.vocabulary_id = CASE x.icd_version WHEN '9' THEN 'ICD9Proc' WHEN '10' THEN 'ICD10PCS' END
   AND REPLACE(c.concept_code, '.', '') = TRIM(x.icd_code)
  UNION ALL
  SELECT 3, CAST(x.hadm_id AS bigint), CAST(x.seq_num AS bigint), x.hcpcs_cd, 'Procedure', x.hcpcs_cd, c.concept_id,
         CAST(x.subject_id AS int), CAST(x.hadm_id AS int),
         COALESCE(CAST(CAST(NULLIF(x.chartdate, '') AS date) AS timestamp), {start}), CAST(NULL AS timestamp)
  FROM {stg}.hcpcsevents x
  JOIN {stg}.admissions a ON a.hadm_id = x.hadm_id
  LEFT JOIN {voc}.concept c
    ON c.vocabulary_id = CASE WHEN {match('TRIM(x.hcpcs_cd)', '^[A-V][0-9]{4}$')} THEN 'HCPCS'
                              WHEN {match('TRIM(x.hcpcs_cd)', '^[0-9]{4}[0-9AFTU]$')} THEN 'CPT4' END
   AND c.concept_code = TRIM(x.hcpcs_cd)),
bill_ev AS (
  SELECT b.rank, b.k1, b.k2, b.k3, COALESCE(m.domain_id, b.home) AS domain, COALESCE(m.target_id, 0) AS concept_id,
         b.source_value, COALESCE(b.source_concept_id, 0) AS source_concept_id, b.person_id, b.visit_id, b.start_dt,
         b.end_dt, {nulls()}
  FROM bill b LEFT JOIN maps m ON m.concept_id_1 = b.source_concept_id),"""

    labs = f"""
ucum AS (
  SELECT concept_code, MIN(concept_id) AS concept_id FROM {voc}.concept
  WHERE vocabulary_id = 'UCUM' AND standard_concept = 'S' AND invalid_reason IS NULL GROUP BY concept_code),
lab_win AS (
  SELECT l.labevent_id, CAST(a.hadm_id AS int) AS hadm,
         ROW_NUMBER() OVER (PARTITION BY l.labevent_id ORDER BY {start}, CAST(a.hadm_id AS int)) AS k
  FROM {stg}.labevents l JOIN {stg}.admissions a ON a.subject_id = l.subject_id
  WHERE NULLIF(l.hadm_id, '') IS NULL AND CAST(l.charttime AS timestamp) >= {start}
    AND CAST(l.charttime AS timestamp) <= CAST(NULLIF(a.dischtime, '') AS timestamp)),
lab_ev AS (
  SELECT 4 AS rank, CAST(l.labevent_id AS bigint) AS k1, CAST(0 AS bigint) AS k2, '' AS k3,
         COALESCE(it.domain_id, 'Measurement') AS domain, COALESCE(si.target_concept_id, 0) AS concept_id,
         CAST(CAST(l.itemid AS int) AS {txt}) AS source_value, 0 AS source_concept_id,
         CAST(l.subject_id AS int) AS person_id, COALESCE(CAST(NULLIF(l.hadm_id, '') AS int), w.hadm) AS visit_id,
         CAST(l.charttime AS timestamp) AS start_dt, CAST(NULL AS timestamp) AS end_dt,
         {nulls(value_as_number=f"CAST(NULLIF(l.valuenum, '') AS {num})",
                value_source_value="NULLIF(l.value, '')",
                operator_concept_id="CASE WHEN UPPER(TRIM(l.value)) LIKE '<=%' THEN 4171754 "
                                    "WHEN UPPER(TRIM(l.value)) LIKE '>=%' THEN 4171755 "
                                    "WHEN UPPER(TRIM(l.value)) LIKE '<%' THEN 4171756 "
                                    "WHEN UPPER(TRIM(l.value)) LIKE '>%' THEN 4172704 "
                                    "WHEN UPPER(TRIM(l.value)) LIKE '=%' THEN 4172703 END",
                unit_concept_id="CASE WHEN NULLIF(TRIM(l.valueuom), '') IS NULL THEN NULL "
                                "ELSE COALESCE(u.concept_id, su.target_concept_id, 0) END",
                unit_source_value="NULLIF(TRIM(l.valueuom), '')",
                range_low=f"CAST(NULLIF(l.ref_range_lower, '') AS {num})",
                range_high=f"CAST(NULLIF(l.ref_range_upper, '') AS {num})")}
  FROM {stg}.labevents l
  LEFT JOIN lab_win w ON w.labevent_id = l.labevent_id AND w.k = 1
  LEFT JOIN {stcm} si ON si.source_vocabulary_id = 'mimiciv_meas_lab_loinc' AND si.invalid_reason IS NULL
   AND si.source_code = CAST(CAST(l.itemid AS int) AS {txt})
  LEFT JOIN {voc}.concept it ON it.concept_id = si.target_concept_id
  LEFT JOIN ucum u ON u.concept_code = TRIM(l.valueuom)
  LEFT JOIN {stcm} su ON su.source_vocabulary_id = 'mimiciv_meas_unit' AND su.invalid_reason IS NULL
   AND su.source_code = TRIM(l.valueuom)),"""

    drugs = f"""
rx AS (
  SELECT p.*, TRIM(COALESCE(CASE WHEN p.drug IN ({CONTAINERS}) THEN ph.medication ELSE p.drug END, '') || ' '
                   || COALESCE(p.prod_strength, '')) AS label,
         CASE WHEN TRIM(p.ndc) IN ('', '0') THEN NULL ELSE TRIM(p.ndc) END AS ndc_code
  FROM {stg}.prescriptions p LEFT JOIN {stg}.pharmacy ph ON ph.pharmacy_id = p.pharmacy_id),
rx_m AS (
  SELECT rx.*, c.concept_id AS ndc_concept, m.target_id, m.domain_id
  FROM rx
  LEFT JOIN {voc}.concept c ON c.vocabulary_id = 'NDC' AND c.concept_code = rx.ndc_code
  LEFT JOIN maps m ON m.concept_id_1 = c.concept_id),
rx_ev AS (
  SELECT 5 AS rank, CAST(r.pharmacy_id AS bigint) AS k1, CAST(0 AS bigint) AS k2, r.drug_type || ':' || r.drug AS k3,
         COALESCE(r.domain_id, dc.domain_id, 'Drug') AS domain,
         COALESCE(r.target_id, sd.target_concept_id, 0) AS concept_id,
         COALESCE(r.ndc_code, SUBSTRING(r.label, 1, 50)) AS source_value,
         COALESCE(r.ndc_concept, 0) AS source_concept_id,
         CAST(r.subject_id AS int) AS person_id, CAST(r.hadm_id AS int) AS visit_id,
         CAST(r.starttime AS timestamp) AS start_dt,
         CASE WHEN CAST(NULLIF(r.stoptime, '') AS timestamp) >= CAST(r.starttime AS timestamp)
              THEN CAST(r.stoptime AS timestamp) ELSE CAST(r.starttime AS timestamp) END AS end_dt,
         {nulls(quantity=f"CASE WHEN {match('TRIM(r.form_val_disp)', '^[0-9]+([.][0-9]+)?$')} "
                         f"THEN CAST(TRIM(r.form_val_disp) AS {num}) END",
                route_concept_id="CASE WHEN NULLIF(TRIM(r.route), '') IS NOT NULL "
                                 "THEN COALESCE(sr.target_concept_id, 0) END",
                route_source_value="NULLIF(TRIM(r.route), '')",
                dose_unit_source_value="NULLIF(TRIM(r.form_unit_disp), '')")}
  FROM rx_m r
  LEFT JOIN {stcm} sd ON r.target_id IS NULL AND sd.source_vocabulary_id = 'mimiciv_drug_ndc'
   AND sd.invalid_reason IS NULL AND sd.source_code = r.label
  LEFT JOIN {voc}.concept dc ON dc.concept_id = sd.target_concept_id
  LEFT JOIN {stcm} sr ON sr.source_vocabulary_id = 'mimiciv_drug_route' AND sr.invalid_reason IS NULL
   AND sr.source_code = NULLIF(TRIM(r.route), '')),"""

    facts = f"""
af AS (
  SELECT a.*, 1 AS k2, 46235654 AS concept_id, 'Insurance' AS source_value, NULLIF(TRIM(a.insurance), '') AS v,
         'mimiciv_obs_insurance' AS voc FROM {stg}.admissions a
  UNION ALL
  SELECT a.*, 2, 40766231, 'Marital status', NULLIF(TRIM(a.marital_status), ''), 'mimiciv_obs_marital'
  FROM {stg}.admissions a
  UNION ALL
  SELECT a.*, 3, 40758030, 'Language', NULLIF(TRIM(a.language), ''), 'mimiciv_obs_language' FROM {stg}.admissions a),
fact_ev AS (
  SELECT 6 AS rank, CAST(a.hadm_id AS bigint) AS k1, CAST(a.k2 AS bigint) AS k2, '' AS k3, 'Observation' AS domain,
         a.concept_id, a.source_value, 0 AS source_concept_id, CAST(a.subject_id AS int) AS person_id,
         CAST(a.hadm_id AS int) AS visit_id, {start} AS start_dt, CAST(NULL AS timestamp) AS end_dt,
         {nulls(value_as_string="SUBSTRING(a.v, 1, 60)", value_as_concept_id="COALESCE(s.target_concept_id, 0)",
                value_source_value="SUBSTRING(a.v, 1, 50)")}
  FROM af a
  LEFT JOIN {stcm} s ON s.source_vocabulary_id = a.voc AND s.invalid_reason IS NULL AND s.source_code = a.v
  WHERE a.v IS NOT NULL
  UNION ALL
  SELECT 7, CAST(g.hadm_id AS bigint), CAST(0 AS bigint), g.drg_type, 'Observation', 4296248,
         g.drg_type || ':' || g.drg_code, 0, CAST(g.subject_id AS int), CAST(g.hadm_id AS int), {start},
         CAST(NULL AS timestamp),
         {nulls(value_as_string="SUBSTRING(NULLIF(TRIM(g.description), ''), 1, 60)",
                value_as_concept_id="CASE WHEN NULLIF(TRIM(g.description), '') IS NOT NULL "
                                    "THEN COALESCE(s.target_concept_id, 0) END",
                value_source_value="SUBSTRING(NULLIF(TRIM(g.description), ''), 1, 50)")}
  FROM {stg}.drgcodes g
  JOIN {stg}.admissions a ON a.hadm_id = g.hadm_id
  LEFT JOIN {stcm} s ON s.source_vocabulary_id = 'mimiciv_obs_drgcodes' AND s.invalid_reason IS NULL
   AND s.source_code = NULLIF(TRIM(g.description), '')),
ev AS (
  SELECT * FROM bill_ev UNION ALL SELECT * FROM lab_ev UNION ALL SELECT * FROM rx_ev UNION ALL SELECT * FROM fact_ev)"""
    events = f"WITH {billing}{labs}{drugs}{facts}"

    def differ(expected: str, actual: str) -> str:
        return f""",
expected AS ({expected}),
actual AS ({actual})
SELECT (SELECT count(*) FROM (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) x)
     + (SELECT count(*) FROM (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) y) AS n"""

    def rows(domain: str, columns: str) -> str:
        return (f"SELECT ROW_NUMBER() OVER (ORDER BY rank, k1, k2, k3{byte}, concept_id) AS id, {columns} "
                f"FROM ev WHERE domain = '{domain}'")

    def type_of(lab: int, rx: int, facts: int) -> str:
        return f"CASE rank WHEN 4 THEN {lab} WHEN 5 THEN {rx} WHEN 6 THEN {facts} ELSE 32821 END"

    def islands(rows_: str, gap: int, name: str) -> str:
        """Gaps and islands (condition_era/drug_era derived.era) over rows (person_id, c, s, e, ...)."""
        return f"""
{name}_p AS (
  SELECT r.*, MAX(e) OVER (PARTITION BY person_id, c ORDER BY s, e ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)
         AS prev FROM ({rows_}) r),
{name}_g AS (
  SELECT q.*, SUM(CASE WHEN prev IS NULL OR s > prev + INTERVAL '{gap}' DAY THEN 1 ELSE 0 END)
              OVER (PARTITION BY person_id, c ORDER BY s, e ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS g
  FROM {name}_p q)"""

    ingredient = (f"SELECT x.person_id, ca.ancestor_concept_id AS c, x.drug_exposure_start_date AS s, "
                  f"x.drug_exposure_end_date AS e FROM {cdm}.drug_exposure x "
                  f"JOIN {voc}.concept_ancestor ca ON ca.descendant_concept_id = x.drug_concept_id "
                  f"JOIN {voc}.concept i ON i.concept_id = ca.ancestor_concept_id "
                  "AND i.concept_class_id = 'Ingredient' "
                  "AND i.vocabulary_id IN ('RxNorm', 'RxNorm Extension') AND i.standard_concept = 'S' "
                  "AND i.invalid_reason IS NULL WHERE x.drug_concept_id <> 0")
    return {
        "procedure_concept_0": f"SELECT count(*) AS n FROM {cdm}.procedure_occurrence WHERE procedure_concept_id = 0",
        "measurement_concept_0": f"SELECT count(*) AS n FROM {cdm}.measurement WHERE measurement_concept_id = 0",
        "drug_rows_device_not_written": f"{events}\nSELECT count(*) AS n FROM ev WHERE rank = 5 AND domain = 'Device'",
        "procedure_rows_differ": events + differ(
            rows("Procedure", "person_id, concept_id, CAST(start_dt AS date) AS d, start_dt, "
                              "CAST(end_dt AS date) AS ed, "
                              "end_dt, 32821 AS type_id, visit_id, source_value, source_concept_id"),
            f"SELECT procedure_occurrence_id, person_id, procedure_concept_id, procedure_date, procedure_datetime, "
            f"procedure_end_date, procedure_end_datetime, procedure_type_concept_id, visit_occurrence_id, "
            f"procedure_source_value, procedure_source_concept_id FROM {cdm}.procedure_occurrence"),
        "measurement_rows_differ": events + differ(
            rows("Measurement", f"person_id, concept_id, CAST(start_dt AS date) AS d, start_dt, "
                                f"{type_of(32856, 32838, 32817)} AS type_id, operator_concept_id, value_as_number, "
                                f"unit_concept_id, range_low, range_high, visit_id, source_value, source_concept_id, "
                                f"unit_source_value, value_source_value"),
            f"SELECT measurement_id, person_id, measurement_concept_id, measurement_date, measurement_datetime, "
            f"measurement_type_concept_id, operator_concept_id, CAST(value_as_number AS {num}), unit_concept_id, "
            f"CAST(range_low AS {num}), CAST(range_high AS {num}), visit_occurrence_id, measurement_source_value, "
            f"measurement_source_concept_id, unit_source_value, value_source_value FROM {cdm}.measurement"),
        "observation_rows_differ": events + differ(
            rows("Observation", f"person_id, concept_id, CAST(start_dt AS date) AS d, start_dt, "
                                f"{type_of(32856, 32838, 32817)} AS type_id, value_as_number, value_as_string, "
                                f"value_as_concept_id, unit_concept_id, visit_id, source_value, source_concept_id, "
                                f"unit_source_value, value_source_value"),
            f"SELECT observation_id, person_id, observation_concept_id, observation_date, observation_datetime, "
            f"observation_type_concept_id, CAST(value_as_number AS {num}), value_as_string, value_as_concept_id, "
            f"unit_concept_id, visit_occurrence_id, observation_source_value, observation_source_concept_id, "
            f"unit_source_value, value_source_value FROM {cdm}.observation"),
        "drug_rows_differ": events + differ(
            rows("Drug", f"person_id, concept_id, CAST(start_dt AS date) AS d, start_dt, "
                         f"CAST(COALESCE(end_dt, start_dt) AS date) AS ed, COALESCE(end_dt, start_dt) AS edt, "
                         f"{type_of(32856, 32838, 32817)} AS type_id, quantity, route_concept_id, visit_id, "
                         f"source_value, source_concept_id, route_source_value, dose_unit_source_value"),
            f"SELECT drug_exposure_id, person_id, drug_concept_id, drug_exposure_start_date, "
            f"drug_exposure_start_datetime, drug_exposure_end_date, drug_exposure_end_datetime, drug_type_concept_id, "
            f"CAST(quantity AS {num}), route_concept_id, visit_occurrence_id, drug_source_value, "
            f"drug_source_concept_id, "
            f"route_source_value, dose_unit_source_value FROM {cdm}.drug_exposure"),
        "death_rows_differ": f"""
WITH h AS (
  SELECT subject_id, MAX(CAST(deathtime AS timestamp)) AS dt FROM {stg}.admissions
  WHERE NULLIF(deathtime, '') IS NOT NULL GROUP BY subject_id)""" + differ(
            "SELECT CAST(p.subject_id AS int) AS person_id, CAST(p.dod AS date) AS death_date, "
            "CASE WHEN CAST(h.dt AS date) = CAST(p.dod AS date) THEN h.dt END AS death_datetime, "
            "CASE WHEN h.dt IS NOT NULL THEN 32817 ELSE 32815 END AS type_id, "
            "CAST(NULL AS int) AS cause_concept_id, CAST(NULL AS int) AS cause_source_concept_id "
            f"FROM {stg}.patients p LEFT JOIN h ON h.subject_id = p.subject_id WHERE NULLIF(p.dod, '') IS NOT NULL",
            f"SELECT person_id, death_date, death_datetime, death_type_concept_id, cause_concept_id, "
            f"cause_source_concept_id FROM {cdm}.death"),
        "condition_era_rows_differ": "WITH" + islands(
            f"SELECT person_id, condition_concept_id AS c, condition_start_date AS s, "
            f"COALESCE(condition_end_date, condition_start_date) AS e FROM {cdm}.condition_occurrence "
            f"WHERE condition_concept_id <> 0", 30, "ce") + """,
ce AS (SELECT person_id, c, MIN(s) AS s, MAX(e) AS e, count(*) AS n FROM ce_g GROUP BY person_id, c, g)""" + differ(
            "SELECT ROW_NUMBER() OVER (ORDER BY person_id, c, s) AS id, person_id, c, s, e, n FROM ce",
            f"SELECT condition_era_id, person_id, condition_concept_id, condition_era_start_date, "
            f"condition_era_end_date, condition_occurrence_count FROM {cdm}.condition_era"),
        "drug_era_rows_differ": "WITH" + islands(ingredient, 0, "sx") + """,
sub AS (SELECT person_id, c, MIN(s) AS s, MAX(e) AS e, count(*) AS n FROM sx_g GROUP BY person_id, c, g),""" + islands(
            f"SELECT person_id, c, s, e, n, {days('e', 's')} AS dd FROM sub", 30, "de")[1:] + f""",
de AS (
  SELECT person_id, c, MIN(s) AS s, MAX(e) AS e, SUM(n) AS n, {days('MAX(e)', 'MIN(s)')} - SUM(dd) AS gap
  FROM de_g GROUP BY person_id, c, g)""" + differ(
            "SELECT ROW_NUMBER() OVER (ORDER BY person_id, c, s) AS id, person_id, c, s, e, n, gap FROM de",
            f"SELECT drug_era_id, person_id, drug_concept_id, drug_era_start_date, drug_era_end_date, "
            f"drug_exposure_count, gap_days FROM {cdm}.drug_era"),
    }


def copies(spark: SparkSession, schema: str, read_table: TableReader) -> list[dict[str, Any]]:
    """Fingerprint recorded at build time = fingerprint of the Parquet files = fingerprint of the PostgreSQL table."""
    rows = []
    for table in build.TABLES:
        path = layer_path("omop", schema, table)
        recorded = json.loads((path / "_lineage.json").read_text(encoding="utf-8"))["fingerprint"]
        parquet = build.fingerprint(spark.read.parquet(str(path)))
        database = build.fingerprint(cdm_ddl.conform(read_table(schema, table), schema, table))
        rows.append({"table": table, "recorded": recorded, "parquet": parquet, "database": database,
                     "ok": recorded == parquet == database})
    return rows


def reruns(source: str) -> dict[str, Any]:
    """Successful builds grouped by (code, inputs): within a group every table except cdm_source (it carries the run
    date and commit) must have the same fingerprint."""
    groups: dict[str, list[dict[str, str]]] = {}
    for path in sorted(runs_dir().glob("*.manifest.json")):
        manifest = json.loads(path.read_text(encoding="utf-8"))
        if manifest.get("pipeline") != f"omop_{source}" or manifest.get("status") != "succeeded":
            continue
        steps = {s["step"]: s for s in manifest["steps"]}
        if "parquet" not in steps or "inputs" not in steps:
            continue
        key = json.dumps({"code": manifest["code_sha256"], "inputs": steps["inputs"]["outputs"]}, sort_keys=True)
        tables = {t: v["fingerprint"] for t, v in steps["parquet"]["outputs"].items() if t != "cdm_source"}
        groups.setdefault(key, []).append(tables)
    repeated = [g for g in groups.values() if len(g) > 1]
    return {"builds": sum(len(g) for g in groups.values()), "groups_with_reruns": len(repeated),
            "reruns_compared": sum(len(g) - 1 for g in repeated),
            "reruns_differ": sum(1 for g in repeated for tables in g[1:] if tables != g[0])}


def run_reconcile(spark: SparkSession, source: str, *, read_sql: SqlReader, read_table: TableReader,
                  write_table: TableWriter, dialect: str = "postgresql", run: RunContext | None = None
                  ) -> tuple[dict[str, Any], RunContext]:
    run = run or RunContext(f"reconcile_{source}")
    cfg = load_config(source)
    sql_checks = queries(cfg["cdm_schema"], cfg["staging_schema"], cfg["vocab_schema"], dialect)
    unknown = sorted(set(cfg["expected"]) - set(sql_checks) - {"tables_whose_copies_differ",
                                                                "reruns_with_different_tables"})
    if unknown:                                    # before any work: a typo must not wait for the whole run
        raise ValueError(f"expected values without a check: {unknown}")
    checks: list[dict[str, Any]] = []
    with run.step("custom_map", staging=cfg["staging_schema"]) as record:
        # the reviewed custom map the build used (vocabulary snapshot), so both implementations read the same input
        snapshot = layer_path("silver", "vocab")
        stcm = spark.read.parquet(str(snapshot / "stcm"))
        write_table(stcm, cfg["staging_schema"], STCM_TABLE)
        info = json.loads((snapshot / "_snapshot.json").read_text(encoding="utf-8"))
        record["metrics"] = {"rows": stcm.count(), "stcm_sha256": info.get("stcm_sha256")}
    with run.step("sql_checks", cdm=cfg["cdm_schema"], staging=cfg["staging_schema"]) as record:
        for name, sql in sql_checks.items():
            actual = int(read_sql(sql).first()["n"])
            expected = cfg["expected"].get(name, {"value": 0, "basis": DESCRIPTIONS.get(name, "")})
            value = None if expected["value"] is None else int(expected["value"])   # None: no independent count
            checks.append({"check": name, "expected": value, "actual": actual, "basis": expected["basis"],
                           "ok": value is None or actual == value})
        record["metrics"] = {c["check"]: c["actual"] for c in checks}
    with run.step("copies_and_reruns") as record:
        copy_rows = copies(spark, cfg["cdm_schema"], read_table)
        rerun = reruns(source)
        record["metrics"] = {"copies": copy_rows, "reruns": rerun}
    checks.append({"check": "tables_whose_copies_differ", "expected": 0,
                   "actual": sum(not r["ok"] for r in copy_rows), "ok": all(r["ok"] for r in copy_rows),
                   "basis": "fingerprint at build time = Parquet files = PostgreSQL table"})
    checks.append({"check": "reruns_with_different_tables", "expected": 0, "actual": rerun["reruns_differ"],
                   "ok": rerun["reruns_differ"] == 0,
                   "basis": f"{rerun['reruns_compared']} rebuild(s) compared with an earlier build from the same "
                            "code and inputs"})
    status = "PASS" if all(c["ok"] for c in checks) else "FAIL"
    return {"status": status, "schema": cfg["cdm_schema"], "checks": checks, "copies": copy_rows,
            "reruns": rerun}, run


def expected_text(value: int | None) -> str:
    return "n/a" if value is None else f"{value:,}"


def write_evidence(source: str, run: RunContext, result: dict[str, Any]) -> Path:
    passed = sum(c["ok"] for c in result["checks"])
    lines = [
        f"# Reconciliation: `{result['schema']}` from `{source}`", "",
        f"Generated by `omop_lakehouse.quality.reconcile` at {utc_now()} (UTC), overwritten on every run. Counts and "
        "fingerprints only.", "",
        "| Item | Value |", "| --- | --- |",
        f"| Status | **{result['status']}** ({passed}/{len(result['checks'])} checks) |",
        f"| Run id | `{run.run_id}` (manifest `data/_runs/{run.run_id}.manifest.json`) |",
        f"| Code | package SHA-256 `{run.code_sha256[:16]}`; git HEAD at run time "
        f"`{(run.git_commit or 'unknown')[:12]}` |",
        "| Method | expected values from earlier evidence; a second implementation in SQL on the staging schema "
        "(COPY-loaded landing files) compared row by row; copies and reruns by fingerprint |", "",
        "| Check | Expected | Actual | Basis | Result |", "| --- | ---: | ---: | --- | --- |"]
    lines += [f"| `{c['check']}` | {expected_text(c['expected'])} | {c['actual']:,} | {c['basis']} | "
              f"{('PASS' if c['ok'] else 'FAIL') if c['expected'] is not None else 'INFO'} |"
              for c in result["checks"]]
    lines += ["", "| CDM table | Fingerprint at build | Parquet | PostgreSQL |", "| --- | --- | --- | --- |"]
    lines += [f"| {r['table']} | `{r['recorded']}` | `{r['parquet']}` | `{r['database']}` |" for r in result["copies"]]
    rr = result["reruns"]
    lines += ["", f"Reruns: {rr['builds']} successful builds in `data/_runs/`, {rr['groups_with_reruns']} group(s) "
              f"with the same code and inputs, {rr['reruns_compared']} rebuild(s) compared, "
              f"{rr['reruns_differ']} with different tables."]
    path = repo_root() / "docs" / "evidence" / f"reconciliation_{source}.md"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        handle.write("\n".join(lines) + "\n")
    return path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Reconcile the OMOP CDM with its source.")
    parser.add_argument("--source", required=True)
    args = parser.parse_args(argv)
    spark = get_spark(f"reconcile_{args.source}", jdbc=True)
    result, run = run_reconcile(spark, args.source, read_sql=lambda sql: jdbc.read_query(spark, sql),
                                read_table=lambda schema, table: jdbc.read_table(spark, schema, table),
                                write_table=lambda df, schema, table: jdbc.write_table(df, schema, table,
                                                                                         truncate_first=True))
    for c in result["checks"]:
        verdict = ("PASS" if c["ok"] else "FAIL") if c["expected"] is not None else "INFO"
        print(f"{verdict}  {c['check']:<30} expected {expected_text(c['expected']):>7}  actual {c['actual']:>7,}")
    evidence = write_evidence(args.source, run, result)
    manifest = run.finish("succeeded" if result["status"] == "PASS" else "failed")
    passed = sum(c["ok"] for c in result["checks"])
    print(f"\n{result['status']}: {passed}/{len(result['checks'])} checks. Evidence -> "
          f"{evidence.relative_to(repo_root()).as_posix()}; run manifest -> "
          f"{manifest.relative_to(repo_root()).as_posix()}")
    spark.stop()
    return 0 if result["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
