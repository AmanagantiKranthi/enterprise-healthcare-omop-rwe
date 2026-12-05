"""Reconciliation of the claims CDM (`cdm_synpuf`, ADR-007) with its source: a second implementation in SQL.

Usage (Spark container, after the CDM build):
    python3.11 -m omop_lakehouse.quality.reconcile_cms --source cms_desynpuf_sample1

The claims ETL is restated in PostgreSQL SQL from the specs (config/mappings/cms_desynpuf_sample1/, ADR-007) and run
on a different path from the Spark build: the staging schema (landing files loaded with COPY, all TEXT; Week 2
scripts/load_staging.py) instead of Bronze/Silver, and the vocabulary tables in PostgreSQL instead of the Parquet
snapshot. Only the key maps are shared (the IDs earlier deliveries received are state, not logic; decision CK-1):
they are copied into the staging schema first. Every CDM table is then recomputed and compared with the loaded CDM
row by row: each side becomes a multiset of row hashes (md5 of the row text, every DDL column cast to the same type)
and the check counts the rows that are in one side and not the other (both directions).

Checks, each a number compared with its expected value (config/quality/reconciliation.yaml):
  1. expected values from earlier evidence (Week 1 row counts, profiling);
  2. `<table>_rows_differ` for the 16 CDM tables, 0 expected;
  3. copies and reruns: PostgreSQL content = Parquet content = the fingerprint recorded at build time; rebuilds from
     the same code and inputs gave the same tables (data/_runs/ manifests).
Work tables (`rc_*`, UNLOGGED) live in the staging schema and are dropped at the end. Evidence (counts only):
docs/evidence/reconciliation_<source>.md.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from omop_lakehouse.common import jdbc
from omop_lakehouse.common.keymap import map_path
from omop_lakehouse.common.paths import layer_path, repo_root, runs_dir
from omop_lakehouse.common.runlog import RunContext, utc_now
from omop_lakehouse.common.spark import get_spark
from omop_lakehouse.omop import build, cdm_ddl
from omop_lakehouse.quality.reconcile import load_config

Execute = Callable[[list[str]], None]
SqlReader = Callable[[str], DataFrame]
TableWriter = Callable[[DataFrame, str, str], None]
TableReader = Callable[[str, str], DataFrame]

KEYMAPS = ("person", "location", "visit", "care_site", "provider")
WORK_TABLES = ("rc_bene", "rc_claims", "rc_keys", "rc_cv", "rc_visits", "rc_codes", "rc_heads", "rc_map",
               "rc_events", "rc_result", *[f"rc_km_{k}" for k in KEYMAPS])
# Session settings of every work and check statement. PostgreSQL runs with mem_limit 4g and a 1 GB /dev/shm
# (docker/compose.yaml). A Parallel Hash join keeps its shared hash table in /dev/shm (up to work_mem x
# hash_mem_multiplier x participants per join): with 128MB the joins of rc_cv asked for more than 1 GB and failed
# with "could not resize shared memory segment ... No space left on device" (2026-12-05). Parallel scans stay on;
# each process builds its own hash table in private memory (at most 64MB x 2 per hash node) and spills the rest to
# temporary files.
SESSION = ["SET LOCAL work_mem = '64MB'", "SET LOCAL enable_parallel_hash = off"]
PG_TYPE = {"integer": "int", "bigint": "bigint", "date": "date", "timestamp": "timestamp", "text": "text",
           "varchar": "text", "numeric": "float8", "float": "float8"}

# The code fields of each claim type, restated from the specs (derived.claim_codes; decisions CE-1, CE-2):
# (column, kind, level, diagnosis position).
FACILITY_CODES = ([("admtng_icd9_dgns_cd", "dx", "header", "admitting")]
                  + [(f"icd9_dgns_cd_{i}", "dx", "header", "principal" if i == 1 else "other") for i in range(1, 11)]
                  + [(f"icd9_prcdr_cd_{i}", "px", "header", None) for i in range(1, 7)]
                  + [(f"hcpcs_cd_{i}", "hcpcs", "detail", None) for i in range(1, 46)])
CARRIER_CODES = ([(f"icd9_dgns_cd_{i}", "dx", "header", "principal" if i == 1 else "other") for i in range(1, 9)]
                 + [(f"line_icd9_dgns_cd_{i}", "dx", "detail", "other") for i in range(1, 14)]
                 + [(f"hcpcs_cd_{i}", "hcpcs", "detail", None) for i in range(1, 14)])
CLAIM_TABLES = (("inpatient", "inpatient_claims", FACILITY_CODES), ("outpatient", "outpatient_claims", FACILITY_CODES),
                ("carrier", "carrier_claims_a", CARRIER_CODES), ("carrier", "carrier_claims_b", CARRIER_CODES))
TYPE_CONCEPT = ("CASE claim_type || '_' || level WHEN 'inpatient_header' THEN 32855 WHEN 'inpatient_detail' THEN "
                "32854 WHEN 'outpatient_header' THEN 32861 WHEN 'outpatient_detail' THEN 32860 WHEN 'carrier_header' "
                "THEN 32873 WHEN 'carrier_detail' THEN 32872 WHEN 'part_d_part_d' THEN 32869 END")
EVENT_ID = ('ROW_NUMBER() OVER (ORDER BY person_id, claim_type COLLATE "C", clm_id, kind COLLATE "C", '
            'code COLLATE "C", concept_id)')
EVENT_TABLES = {"condition_occurrence": "Condition", "procedure_occurrence": "Procedure", "drug_exposure": "Drug",
                "device_exposure": "Device", "measurement": "Measurement", "observation": "Observation"}
TABLES = ("cdm_source", "location", "care_site", "provider", "person", "observation_period", "visit_occurrence",
          *EVENT_TABLES, "death", "condition_era", "drug_era")


def date(column: str) -> str:
    return f"to_date(NULLIF(TRIM({column}), ''), 'YYYYMMDD')"


def text(column: str) -> str:
    return f"NULLIF(TRIM({column}), '')"


def number(column: str, pg_type: str) -> str:
    return f"CAST(NULLIF(TRIM({column}), '') AS {pg_type})"


def work_statements(stg: str, voc: str) -> list[tuple[str, str]]:
    """(name, SQL) creating the rc_* work tables: the claims ETL restated in SQL, up to the event rows."""
    bene = " UNION ALL ".join(
        f"SELECT {y} AS year, desynpuf_id, {date('bene_birth_dt')} AS birth, {date('bene_death_dt')} AS death, "
        f"{number('bene_sex_ident_cd', 'smallint')} AS sex, {number('bene_race_cd', 'smallint')} AS race, "
        f"{number('sp_state_code', 'smallint')} AS state, {number('bene_county_cd', 'int')} AS county, "
        f"GREATEST({number('bene_hi_cvrage_tot_mons', 'smallint')}, {number('bene_smi_cvrage_tot_mons', 'smallint')}, "
        f"{number('bene_hmo_cvrage_tot_mons', 'smallint')}, {number('plan_cvrg_mos_num', 'smallint')}) AS months "
        f"FROM {stg}.beneficiary_summary_{y}" for y in (2008, 2009, 2010))
    # A claim is one visit (CV-3): its dates, provider number and attending NPI are the first non-empty values in
    # segment order. Carrier claims have one row; institution = tax_num_1 (ETL-CMS visit key).
    facility = " UNION ALL ".join(
        f"SELECT '{t}' AS claim_type, desynpuf_id, CAST(clm_id AS bigint) AS clm_id, "
        f"CAST(segment AS smallint) AS segment, {date('clm_from_dt')} AS f, {date('clm_thru_dt')} AS t, "
        f"{text('prvdr_num')} AS inst, {text('at_physn_npi')} AS npi FROM {stg}.{table}"
        for t, table, _ in CLAIM_TABLES[:2])
    first = "(array_agg({c} ORDER BY segment) FILTER (WHERE {c} IS NOT NULL))[1] AS {c}"
    carrier = " UNION ALL ".join(
        f"SELECT 'carrier', desynpuf_id, CAST(clm_id AS bigint), CAST(1 AS smallint), {date('clm_from_dt')}, "
        f"{date('clm_thru_dt')}, FALSE, {text('tax_num_1')}, {text('prf_physn_npi_1')} FROM {stg}.{table}"
        for _, table, _ in CLAIM_TABLES[2:])
    claims = f"""
CREATE UNLOGGED TABLE {stg}.rc_claims AS
WITH fac AS ({facility}),
claim AS (SELECT claim_type, clm_id, {', '.join(first.format(c=c) for c in ('f', 't', 'inst', 'npi'))}
          FROM fac GROUP BY claim_type, clm_id),
rows_ AS (
  SELECT r.claim_type, r.desynpuf_id, r.clm_id, r.segment, c.f, c.t, (r.f IS NULL AND c.f IS NOT NULL) AS inherited,
         c.inst, c.npi
  FROM fac r JOIN claim c ON c.claim_type = r.claim_type AND c.clm_id = r.clm_id
  UNION ALL {carrier})
SELECT r.*, concat_ws('|', claim_type, desynpuf_id, to_char(f, 'YYYY-MM-DD'), to_char(t, 'YYYY-MM-DD'),
                      COALESCE(inst, '')) AS own_key
FROM rows_ r"""
    # Roll-up (CV-1): an outpatient or carrier key within an inpatient key of the same person joins the earliest one.
    keys = f"""
CREATE UNLOGGED TABLE {stg}.rc_keys AS
WITH k AS (SELECT DISTINCT claim_type, desynpuf_id, f, t, inst, own_key FROM {stg}.rc_claims WHERE f IS NOT NULL),
ip AS (SELECT desynpuf_id, f, t, own_key FROM k WHERE claim_type = 'inpatient'),
roll AS (
  SELECT DISTINCT ON (o.own_key) o.own_key, ip.own_key AS ip_key
  FROM k o JOIN ip ON ip.desynpuf_id = o.desynpuf_id AND o.f >= ip.f AND o.t <= ip.t
  WHERE o.claim_type <> 'inpatient'
  ORDER BY o.own_key, ip.f, ip.t, ip.own_key COLLATE "C")
SELECT k.claim_type, k.own_key, COALESCE(roll.ip_key, k.own_key) AS visit_key
FROM k LEFT JOIN roll ON roll.own_key = k.own_key"""
    cv = f"""
CREATE UNLOGGED TABLE {stg}.rc_cv AS
SELECT c.claim_type, c.clm_id, c.segment, c.f, c.t, c.inst, c.own_key, k.visit_key, kp.id AS person_id,
       kv.id AS visit_id, kpr.id AS provider_id, kc.id AS care_site_id
FROM {stg}.rc_claims c
JOIN {stg}.rc_keys k ON k.own_key = c.own_key
LEFT JOIN {stg}.rc_km_person kp ON kp.key = c.desynpuf_id
LEFT JOIN {stg}.rc_km_visit kv ON kv.key = k.visit_key
LEFT JOIN {stg}.rc_km_provider kpr ON kpr.key = c.npi
LEFT JOIN {stg}.rc_km_care_site kc ON c.claim_type <> 'carrier' AND kc.key = c.inst
WHERE c.f IS NOT NULL"""
    # One visit per visit key, from the key's own claims (the first by clm_id, segment); CV-2 concepts.
    visits = f"""
CREATE UNLOGGED TABLE {stg}.rc_visits AS
WITH v AS (
  SELECT DISTINCT ON (visit_id) visit_id AS visit_occurrence_id, person_id,
         CASE claim_type WHEN 'inpatient' THEN 9201 ELSE 9202 END AS visit_concept_id,
         f AS visit_start_date, CAST(f AS timestamp) AS visit_start_datetime, t AS visit_end_date,
         CAST(t AS timestamp) AS visit_end_datetime,
         CASE claim_type WHEN 'inpatient' THEN 32853 WHEN 'outpatient' THEN 32859 ELSE 32871 END
           AS visit_type_concept_id,
         provider_id, care_site_id, claim_type AS visit_source_value, 0 AS visit_source_concept_id
  FROM {stg}.rc_cv WHERE own_key = visit_key ORDER BY visit_id, clm_id, segment)
SELECT v.*, LAG(visit_occurrence_id) OVER (PARTITION BY person_id ORDER BY visit_start_date NULLS FIRST,
                                           visit_end_date NULLS FIRST, visit_occurrence_id)
            AS preceding_visit_occurrence_id
FROM v"""

    def unpivot(claim_type: str, table: str, fields: list[tuple[str, str, str, str | None]]) -> str:
        values = ", ".join(f"('{c}', '{k}', '{lvl}', {'CAST(NULL AS text)' if s is None else repr(s)}, x.{c})"
                           for c, k, lvl, s in fields)
        return (f"SELECT '{claim_type}' AS claim_type, CAST(x.clm_id AS bigint) AS clm_id, v.field, v.kind, v.level, "
                f"v.status, NULLIF(TRIM(v.code), '') AS code FROM {stg}.{table} x "
                f"CROSS JOIN LATERAL (VALUES {values}) AS v(field, kind, level, status, code)")

    # The same code in several positions of one claim is one event: header before detail, then principal >
    # admitting > other (CE-2).
    codes = f"""
CREATE UNLOGGED TABLE {stg}.rc_codes AS
SELECT DISTINCT ON (claim_type, clm_id, kind, code) claim_type, clm_id, kind, level, status, code
FROM ({' UNION ALL '.join(unpivot(*t) for t in CLAIM_TABLES)}) raw
WHERE code IS NOT NULL
ORDER BY claim_type, clm_id, kind, code,
         CASE WHEN level = 'header' THEN 0 ELSE 10 END
         + CASE status WHEN 'principal' THEN 1 WHEN 'admitting' THEN 2 WHEN 'other' THEN 3 ELSE 9 END,
         field COLLATE "C"
"""
    heads = f"""
CREATE UNLOGGED TABLE {stg}.rc_heads AS
SELECT DISTINCT ON (claim_type, clm_id) claim_type, clm_id, person_id, visit_id, provider_id, f, t
FROM {stg}.rc_cv ORDER BY claim_type, clm_id, segment"""
    # Source concept by code kind (CE-1): dots ignored for ICD-9; procedure fields try ICD9Proc, then ICD9CM.
    no_dots = "REPLACE(concept_code, '.', '')"
    vocab_rule = " UNION ALL ".join(
        f"SELECT '{kind}' AS kind, {no_dots if dots else 'concept_code'} AS code, {priority} AS priority, concept_id "
        f"FROM {voc}.concept WHERE vocabulary_id = '{vocabulary}'"
        for kind, vocabulary, priority, dots in (("dx", "ICD9CM", 0, True), ("px", "ICD9Proc", 0, True),
                                                 ("px", "ICD9CM", 1, True), ("hcpcs", "HCPCS", 0, False),
                                                 ("ndc", "NDC", 0, False)))
    mapping = f"""
CREATE UNLOGGED TABLE {stg}.rc_map AS
WITH codes AS (
  SELECT DISTINCT kind, code FROM {stg}.rc_codes
  UNION SELECT 'ndc', {text('prod_srvc_id')} FROM {stg}.prescription_drug_events
  WHERE {text('prod_srvc_id')} IS NOT NULL),
cand AS (SELECT c.kind, c.code, r.priority, r.concept_id FROM codes c JOIN ({vocab_rule}) r
         ON r.kind = c.kind AND r.code = c.code),
best AS (
  SELECT kind, code, MIN(concept_id) AS source_concept_id
  FROM (SELECT c.*, MIN(priority) OVER (PARTITION BY kind, code) AS top FROM cand c) x
  WHERE priority = top GROUP BY kind, code),
maps AS (
  SELECT DISTINCT r.concept_id_1, t.concept_id AS target, t.domain_id
  FROM {voc}.concept_relationship r JOIN {voc}.concept t ON t.concept_id = r.concept_id_2
  WHERE r.relationship_id = 'Maps to' AND r.invalid_reason IS NULL AND t.standard_concept = 'S'
    AND t.invalid_reason IS NULL)
SELECT c.kind, c.code, b.source_concept_id, m.target, m.domain_id
FROM codes c LEFT JOIN best b ON b.kind = c.kind AND b.code = c.code
LEFT JOIN maps m ON m.concept_id_1 = b.source_concept_id"""
    # One row per event and target; domain = the target's, else the code kind's home (CE-1); Part D (CD-1).
    events = f"""
CREATE UNLOGGED TABLE {stg}.rc_events AS
SELECT h.person_id, c.claim_type, c.clm_id, c.kind, c.level, c.status, c.code,
       COALESCE(m.source_concept_id, 0) AS source_concept_id, COALESCE(m.target, 0) AS concept_id,
       COALESCE(m.domain_id, CASE c.kind WHEN 'dx' THEN 'Condition' WHEN 'ndc' THEN 'Drug' ELSE 'Procedure' END)
         AS domain,
       h.visit_id, h.provider_id, h.f AS start_date, h.t AS end_date, CAST(NULL AS float8) AS quantity,
       CAST(NULL AS int) AS days_supply
FROM {stg}.rc_codes c
JOIN {stg}.rc_heads h ON h.claim_type = c.claim_type AND h.clm_id = c.clm_id
LEFT JOIN {stg}.rc_map m ON m.kind = c.kind AND m.code = c.code
UNION ALL
SELECT kp.id, 'part_d', p.pde_id, 'ndc', 'part_d', CAST(NULL AS text), p.code, COALESCE(m.source_concept_id, 0),
       COALESCE(m.target, 0), COALESCE(m.domain_id, 'Drug'), CAST(NULL AS int), CAST(NULL AS int), p.srvc,
       CASE WHEN p.days > 0 THEN p.srvc + (p.days - 1) ELSE p.srvc END, CASE WHEN p.qty > 0 THEN p.qty END,
       CASE WHEN p.days > 0 THEN p.days END
FROM (SELECT desynpuf_id, CAST(pde_id AS bigint) AS pde_id, {date('srvc_dt')} AS srvc,
             {text('prod_srvc_id')} AS code, {number('days_suply_num', 'int')} AS days,
             {number('qty_dspnsd_num', 'float8')} AS qty
      FROM {stg}.prescription_drug_events) p
LEFT JOIN {stg}.rc_km_person kp ON kp.key = p.desynpuf_id
LEFT JOIN {stg}.rc_map m ON m.kind = 'ndc' AND m.code = p.code
WHERE p.srvc IS NOT NULL AND p.code IS NOT NULL"""
    return [("rc_bene", f"CREATE UNLOGGED TABLE {stg}.rc_bene AS {bene}"), ("rc_claims", claims), ("rc_keys", keys),
            ("rc_cv", cv), ("rc_visits", visits), ("rc_codes", codes), ("rc_heads", heads), ("rc_map", mapping),
            ("rc_events", events)]


def differ(cdm: str, table: str, expected: dict[str, str], source: str, ctes: str = "") -> str:
    """Rows in one side only (both directions) between the expected rows (column -> SQL expression over `source`;
    DDL columns not named are NULL) and the CDM table, compared as multisets of row hashes."""
    columns = cdm_ddl.columns(cdm, table)
    unknown = sorted(set(expected) - {c.name for c in columns})
    if unknown:
        raise ValueError(f"{table}: expected columns not in the DDL: {unknown}")

    def cast(c: cdm_ddl.CdmColumn, expr: str) -> str:
        return f"CAST({expr} AS {PG_TYPE[c.sql_type.split('(')[0].lower()]})"

    e_cols = ", ".join(f"{cast(c, expected.get(c.name, 'NULL'))} AS {c.name}" for c in columns)
    a_cols = ", ".join(f"{cast(c, c.name)} AS {c.name}" for c in columns)
    row = ", ".join(c.name for c in columns)
    with_ = f"WITH {ctes}," if ctes else "WITH"
    return f"""{with_}
e AS (SELECT {e_cols} FROM {source}),
a AS (SELECT {a_cols} FROM {cdm}.{table}),
he AS (SELECT CAST(md5(CAST(ROW({row}) AS text)) AS uuid) AS h, count(*) AS n FROM e GROUP BY 1),
ha AS (SELECT CAST(md5(CAST(ROW({row}) AS text)) AS uuid) AS h, count(*) AS n FROM a GROUP BY 1)
SELECT CAST(COALESCE(SUM(ABS(COALESCE(he.n, 0) - COALESCE(ha.n, 0))), 0) AS bigint) AS n
FROM he FULL JOIN ha ON ha.h = he.h"""


def islands(name: str, rows: str, keys: str, gap: int) -> str:
    """Gaps and islands over rows (keys, s, e): a row starts a new group when s is more than `gap` days after the
    latest e before it (the observation-period and era rules)."""
    order = f"PARTITION BY {keys} ORDER BY s NULLS FIRST, e NULLS FIRST"
    return f"""
{name}_p AS (SELECT r.*, MAX(e) OVER ({order} ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prev
             FROM ({rows}) r),
{name}_g AS (SELECT q.*, SUM(CASE WHEN prev IS NULL OR s > prev + {gap} THEN 1 ELSE 0 END)
                        OVER ({order} ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS grp
             FROM {name}_p q)"""


def checks(cdm: str, stg: str, voc: str) -> dict[str, str]:
    """One SQL statement per check, each returning one row with column n."""
    latest = (f"(SELECT DISTINCT ON (desynpuf_id) * FROM {stg}.rc_bene ORDER BY desynpuf_id, year DESC) l "
              f"LEFT JOIN {stg}.rc_km_person kp ON kp.key = l.desynpuf_id "
              f"LEFT JOIN {stg}.rc_km_location kl ON kl.key = concat_ws('-', CAST(l.state AS text), "
              f"CAST(l.county AS text))")
    staging = " + ".join(f"(SELECT count(*) FROM {stg}.{t})" for t in (
        "beneficiary_summary_2008", "beneficiary_summary_2009", "beneficiary_summary_2010", "inpatient_claims",
        "outpatient_claims", "carrier_claims_a", "carrier_claims_b", "prescription_drug_events"))
    out: dict[str, str] = {"staging_rows": f"SELECT {staging} AS n",
                           "rows_person": f"SELECT count(*) AS n FROM {cdm}.person"}
    # cdm_source holds run metadata (date, commit): one row with the vocabulary release and the source release date
    out["cdm_source_rows_differ"] = f"""
SELECT (SELECT count(*) FROM {cdm}.cdm_source) - 1
     + (SELECT count(*) FROM {cdm}.cdm_source
        WHERE vocabulary_version IS DISTINCT FROM (SELECT vocabulary_version FROM {voc}.vocabulary
                                                   WHERE vocabulary_id = 'None')
           OR source_release_date IS DISTINCT FROM DATE '2012-11-29' OR cdm_version IS DISTINCT FROM '5.4') AS n"""
    out["location_rows_differ"] = differ(cdm, "location", {
        "location_id": "x.location_id", "state": "CAST(x.state AS text)", "county": "CAST(x.county AS text)",
        "location_source_value": "concat_ws('-', CAST(x.state AS text), CAST(x.county AS text))",
        "country_concept_id": "4330442", "country_source_value": "'US'"},
        f"(SELECT DISTINCT kl.id AS location_id, l.state, l.county FROM {latest}) x")
    out["person_rows_differ"] = differ(cdm, "person", {
        "person_id": "kp.id", "gender_concept_id": "CASE l.sex WHEN 1 THEN 8507 WHEN 2 THEN 8532 ELSE 0 END",
        "year_of_birth": "EXTRACT(YEAR FROM l.birth)", "month_of_birth": "EXTRACT(MONTH FROM l.birth)",
        "day_of_birth": "EXTRACT(DAY FROM l.birth)", "birth_datetime": "l.birth",
        "race_concept_id": "CASE l.race WHEN 1 THEN 8527 WHEN 2 THEN 8516 ELSE 0 END",
        "ethnicity_concept_id": "CASE l.race WHEN 5 THEN 38003563 WHEN 1 THEN 38003564 WHEN 2 THEN 38003564 ELSE 0 END",
        "location_id": "kl.id", "person_source_value": "l.desynpuf_id", "gender_source_value": "l.sex",
        "gender_source_concept_id": "0", "race_source_value": "l.race", "race_source_concept_id": "0",
        "ethnicity_source_value": "l.race", "ethnicity_source_concept_id": "0"}, latest)
    out["death_rows_differ"] = differ(cdm, "death", {
        "person_id": "kp.id", "death_date": "d.death", "death_datetime": "d.death", "death_type_concept_id": "32813"},
        f"(SELECT DISTINCT ON (desynpuf_id) desynpuf_id, death FROM {stg}.rc_bene WHERE death IS NOT NULL "
        f"ORDER BY desynpuf_id, year DESC) d LEFT JOIN {stg}.rc_km_person kp ON kp.key = d.desynpuf_id")
    out["visit_occurrence_rows_differ"] = differ(cdm, "visit_occurrence", {c.name: c.name for c in cdm_ddl.columns(
        cdm, "visit_occurrence") if c.name not in ("admitted_from_concept_id", "admitted_from_source_value",
                                                   "discharged_to_concept_id", "discharged_to_source_value")},
        f"{stg}.rc_visits")
    out["care_site_rows_differ"] = differ(cdm, "care_site", {
        "care_site_id": "care_site_id", "place_of_service_concept_id": "CASE ip WHEN 1 THEN 8717 ELSE 8756 END",
        "care_site_source_value": "inst",
        "place_of_service_source_value": "CASE ip WHEN 1 THEN 'Inpatient Facility' ELSE 'Outpatient Facility' END"},
        f"(SELECT care_site_id, inst, MAX(CASE WHEN claim_type = 'inpatient' THEN 1 ELSE 0 END) AS ip "
        f"FROM {stg}.rc_cv WHERE claim_type <> 'carrier' AND care_site_id IS NOT NULL GROUP BY care_site_id, inst) c")
    npis = " UNION ALL ".join(
        f"SELECT '{claim_type}' AS claim_type, CAST(x.clm_id AS bigint) AS clm_id, {text('v.npi')} AS npi "
        f"FROM {stg}.{table} x CROSS JOIN LATERAL (VALUES "
        + ", ".join(f"(x.{c})" for c in (["at_physn_npi", "op_physn_npi", "ot_physn_npi"] if claim_type != "carrier"
                                        else [f"prf_physn_npi_{i}" for i in range(1, 14)]))
        + ") AS v(npi)" for claim_type, table, _ in CLAIM_TABLES)
    out["provider_rows_differ"] = differ(cdm, "provider", {
        "provider_id": "kp.id", "npi": "n.npi", "provider_source_value": "n.npi"},
        f"(SELECT DISTINCT n.npi FROM ({npis}) n JOIN (SELECT DISTINCT claim_type, clm_id FROM {stg}.rc_cv) k "
        f"ON k.claim_type = n.claim_type AND k.clm_id = n.clm_id WHERE n.npi IS NOT NULL) n "
        f"JOIN {stg}.rc_km_provider kp ON kp.key = n.npi")
    status = ("CASE status WHEN 'principal' THEN 32902 WHEN 'admitting' THEN 32901 WHEN 'other' THEN 32908 END")
    common = {"person_id": "person_id", "provider_id": "provider_id", "visit_occurrence_id": "visit_id"}
    event_columns = {
        "condition_occurrence": {
            "condition_occurrence_id": EVENT_ID, "condition_concept_id": "concept_id",
            "condition_start_date": "start_date", "condition_start_datetime": "start_date",
            "condition_end_date": "end_date", "condition_end_datetime": "end_date",
            "condition_type_concept_id": TYPE_CONCEPT, "condition_status_concept_id": status,
            "condition_source_value": "code", "condition_source_concept_id": "source_concept_id",
            "condition_status_source_value": "status"},
        "procedure_occurrence": {
            "procedure_occurrence_id": EVENT_ID, "procedure_concept_id": "concept_id", "procedure_date": "start_date",
            "procedure_datetime": "start_date", "procedure_end_date": "end_date",
            "procedure_end_datetime": "end_date", "procedure_type_concept_id": TYPE_CONCEPT,
            "procedure_source_value": "code", "procedure_source_concept_id": "source_concept_id"},
        "drug_exposure": {
            "drug_exposure_id": EVENT_ID, "drug_concept_id": "concept_id", "drug_exposure_start_date": "start_date",
            "drug_exposure_start_datetime": "start_date", "drug_exposure_end_date": "end_date",
            "drug_exposure_end_datetime": "end_date", "drug_type_concept_id": TYPE_CONCEPT, "quantity": "quantity",
            "days_supply": "days_supply", "drug_source_value": "code", "drug_source_concept_id": "source_concept_id"},
        "device_exposure": {
            "device_exposure_id": EVENT_ID, "device_concept_id": "concept_id",
            "device_exposure_start_date": "start_date", "device_exposure_start_datetime": "start_date",
            "device_exposure_end_date": "end_date", "device_exposure_end_datetime": "end_date",
            "device_type_concept_id": TYPE_CONCEPT, "device_source_value": "code",
            "device_source_concept_id": "source_concept_id"},
        "measurement": {
            "measurement_id": EVENT_ID, "measurement_concept_id": "concept_id", "measurement_date": "start_date",
            "measurement_datetime": "start_date", "measurement_type_concept_id": TYPE_CONCEPT,
            "measurement_source_value": "code", "measurement_source_concept_id": "source_concept_id"},
        "observation": {
            "observation_id": EVENT_ID, "observation_concept_id": "concept_id", "observation_date": "start_date",
            "observation_datetime": "start_date", "observation_type_concept_id": TYPE_CONCEPT,
            "observation_source_value": "code", "observation_source_concept_id": "source_concept_id"},
    }
    for table, domain in EVENT_TABLES.items():
        out[f"{table}_rows_differ"] = differ(cdm, table, {**common, **event_columns[table]},
                                             f"{stg}.rc_events WHERE domain = '{domain}'")
    # CO-1 (1.1.0): enrolled years (coverage months > 0; Jan 1 to Dec 31 or the death date) united with the visits and
    # the dispensing dates of the drug exposures, merged when they overlap or touch.
    intervals = (f"SELECT kp.id AS person_id, make_date(b.year, 1, 1) AS s, "
                 f"LEAST(make_date(b.year, 12, 31), b.death) AS e FROM {stg}.rc_bene b "
                 f"LEFT JOIN {stg}.rc_km_person kp ON kp.key = b.desynpuf_id WHERE b.months > 0 "
                 f"AND make_date(b.year, 1, 1) <= LEAST(make_date(b.year, 12, 31), b.death) "
                 f"UNION ALL SELECT person_id, visit_start_date, visit_end_date FROM {stg}.rc_visits "
                 f"UNION ALL SELECT person_id, start_date, start_date FROM {stg}.rc_events WHERE domain = 'Drug'")
    out["observation_period_rows_differ"] = differ(cdm, "observation_period", {
        "observation_period_id": "ROW_NUMBER() OVER (ORDER BY person_id, s)", "person_id": "person_id",
        "observation_period_start_date": "s", "observation_period_end_date": "e",
        "period_type_concept_id": "32813"},
        "op", islands("o", intervals, "person_id", 1).lstrip()
        + ",\nop AS (SELECT person_id, MIN(s) AS s, MAX(e) AS e FROM o_g GROUP BY person_id, grp)")
    out["condition_era_rows_differ"] = differ(cdm, "condition_era", {
        "condition_era_id": "ROW_NUMBER() OVER (ORDER BY person_id, c, s)", "person_id": "person_id",
        "condition_concept_id": "c", "condition_era_start_date": "s", "condition_era_end_date": "e",
        "condition_occurrence_count": "n"}, "ce",
        islands("ce", f"SELECT person_id, condition_concept_id AS c, condition_start_date AS s, "
                      f"COALESCE(condition_end_date, condition_start_date) AS e FROM {cdm}.condition_occurrence "
                      f"WHERE condition_concept_id <> 0", "person_id, c", 30).lstrip()
        + ",\nce AS (SELECT person_id, c, MIN(s) AS s, MAX(e) AS e, count(*) AS n FROM ce_g "
          "GROUP BY person_id, c, grp)")
    ingredient = (f"SELECT x.person_id, ca.ancestor_concept_id AS c, x.drug_exposure_start_date AS s, "
                  f"x.drug_exposure_end_date AS e FROM {cdm}.drug_exposure x "
                  f"JOIN {voc}.concept_ancestor ca ON ca.descendant_concept_id = x.drug_concept_id "
                  f"JOIN {voc}.concept i ON i.concept_id = ca.ancestor_concept_id "
                  "AND i.concept_class_id = 'Ingredient' "
                  "AND i.vocabulary_id IN ('RxNorm', 'RxNorm Extension') AND i.standard_concept = 'S' "
                  "AND i.invalid_reason IS NULL WHERE x.drug_concept_id <> 0")
    out["drug_era_rows_differ"] = differ(cdm, "drug_era", {
        "drug_era_id": "ROW_NUMBER() OVER (ORDER BY person_id, c, s)", "person_id": "person_id",
        "drug_concept_id": "c", "drug_era_start_date": "s", "drug_era_end_date": "e", "drug_exposure_count": "n",
        "gap_days": "gap"}, "de",
        islands("sx", ingredient, "person_id, c", 0).lstrip()
        + ",\nsub AS (SELECT person_id, c, MIN(s) AS s, MAX(e) AS e, count(*) AS n FROM sx_g "
          "GROUP BY person_id, c, grp),"
        + islands("de", "SELECT person_id, c, s, e, n, e - s AS dd FROM sub", "person_id, c", 30)
        + ",\nde AS (SELECT person_id, c, MIN(s) AS s, MAX(e) AS e, SUM(n) AS n, (MAX(e) - MIN(s)) - SUM(dd) AS gap "
          "FROM de_g GROUP BY person_id, c, grp)")
    return out


DESCRIPTIONS = {
    "cdm_source_rows_differ": "one row; vocabulary_version = vocabulary 'None' row; source release 2012-11-29; CDM 5.4",
    "location_rows_differ": "state-county of each person's latest year (CK-1 key map)",
    "person_rows_differ": "latest year: birth date, sex, race/ethnicity (CP-1, CP-2), location",
    "death_rows_differ": "death date of the latest year that has one (CDE-1)",
    "visit_occurrence_rows_differ": "visit keys, inpatient roll-up, one visit per claim (CV-1 to CV-3), preceding",
    "care_site_rows_differ": "provider numbers of the included facility claims, inpatient 8717 else 8756 (CS-1)",
    "provider_rows_differ": "every NPI of the included claims (CS-1)",
    "condition_occurrence_rows_differ": "every row recomputed: codes unpivoted, one per claim (CE-2), mapped, routed",
    "procedure_occurrence_rows_differ": "every row recomputed (ICD9Proc, else ICD9CM; HCPCS; routed rows)",
    "drug_exposure_rows_differ": "every row recomputed (Part D dates and quantities CD-1; HCPCS and routed rows)",
    "device_exposure_rows_differ": "every row recomputed (routed by the target's domain)",
    "measurement_rows_differ": "every row recomputed (routed by the target's domain)",
    "observation_rows_differ": "every row recomputed (routed by the target's domain)",
    "observation_period_rows_differ": "enrolled years + visits + drug dispensing dates, merged (CO-1 1.1.0)",
    "condition_era_rows_differ": "condition eras recomputed in SQL from CONDITION_OCCURRENCE (30-day window)",
    "drug_era_rows_differ": "drug eras recomputed in SQL from DRUG_EXPOSURE and concept_ancestor (30-day window)",
}


def load_keymaps(spark: SparkSession, cdm: str, stg: str, execute: Execute, write_table: TableWriter) -> dict:
    """The CDM's key maps into the staging schema (rc_km_<name>): the IDs earlier deliveries received."""
    execute([f"DROP TABLE IF EXISTS {stg}.rc_km_{k}" for k in KEYMAPS]
            + [f"CREATE UNLOGGED TABLE {stg}.rc_km_{k} (key text, id int)" for k in KEYMAPS])
    rows = {}
    for name in KEYMAPS:
        path = map_path(cdm, name)
        df = spark.read.parquet(str(path)).select(F.col("key").cast("string"), F.col("id").cast("int"))
        write_table(df, stg, f"rc_km_{name}")
        rows[name] = df.count()
    execute([f"CREATE UNIQUE INDEX ON {stg}.rc_km_{k} (key)" for k in KEYMAPS]
            + [f"ANALYZE {stg}.rc_km_{k}" for k in KEYMAPS])
    return rows


def copies(spark: SparkSession, schema: str, read_table: TableReader) -> list[dict[str, Any]]:
    """Fingerprint recorded at build time = fingerprint of the Parquet files = fingerprint of the PostgreSQL table."""
    rows = []
    for table in TABLES:
        path = layer_path("omop", schema, table)
        recorded = json.loads((path / "_lineage.json").read_text(encoding="utf-8"))["fingerprint"]
        parquet = build.fingerprint(spark.read.parquet(str(path)))
        database = build.fingerprint(cdm_ddl.conform(read_table(schema, table), schema, table))
        rows.append({"table": table, "recorded": recorded, "parquet": parquet, "database": database,
                     "ok": recorded == parquet == database})
    return rows


def reruns(source: str) -> dict[str, Any]:
    """Successful claims builds grouped by (code, inputs): within a group every table except cdm_source must have the
    same fingerprint."""
    groups: dict[str, list[dict[str, str]]] = {}
    for path in sorted(runs_dir().glob("*.manifest.json")):
        manifest = json.loads(path.read_text(encoding="utf-8"))
        if manifest.get("pipeline") != f"omop_claims_{source}" or manifest.get("status") != "succeeded":
            continue
        steps = {s["step"]: s for s in manifest["steps"]}
        if "staged parquet" not in steps or "inputs" not in steps:
            continue
        key = json.dumps({"code": manifest["code_sha256"], "inputs": steps["inputs"]["outputs"]}, sort_keys=True)
        tables = {t: v["fingerprint"] for t, v in steps["staged parquet"]["outputs"].items() if t != "cdm_source"}
        groups.setdefault(key, []).append(tables)
    repeated = [g for g in groups.values() if len(g) > 1]
    return {"builds": sum(len(g) for g in groups.values()), "groups_with_reruns": len(repeated),
            "reruns_compared": sum(len(g) - 1 for g in repeated),
            "reruns_differ": sum(1 for g in repeated for tables in g[1:] if tables != g[0])}


def run_reconcile(spark: SparkSession, source: str, *, execute: Execute, read_sql: SqlReader,
                  write_table: TableWriter, read_table: TableReader, run: RunContext | None = None,
                  keep_work_tables: bool = False) -> tuple[dict[str, Any], RunContext]:
    run = run or RunContext(f"reconcile_{source}")
    cfg = load_config(source)
    cdm, stg, voc = cfg["cdm_schema"], cfg["staging_schema"], cfg["vocab_schema"]
    sql_checks = checks(cdm, stg, voc)
    unknown = sorted(set(cfg["expected"]) - set(sql_checks))
    if unknown:                                    # before any work: a typo must not wait for the whole run
        raise ValueError(f"expected values without a check: {unknown}")
    results: list[dict[str, Any]] = []
    drop = [f"DROP TABLE IF EXISTS {stg}.{t}" for t in WORK_TABLES]
    execute(drop)
    try:
        with run.step("keymaps", cdm=cdm, staging=stg) as record:
            record["metrics"] = load_keymaps(spark, cdm, stg, execute, write_table)
        with run.step("second_implementation", staging=stg, vocab=voc) as record:
            seconds = {}
            for name, sql in work_statements(stg, voc):
                t0 = time.monotonic()
                execute([*SESSION, sql, f"ANALYZE {stg}.{name}"])
                seconds[name] = round(time.monotonic() - t0, 1)
                run.log("work table", table=name, seconds=seconds[name])
            record["metrics"] = seconds
        with run.step("sql_checks", cdm=cdm, staging=stg) as record:
            execute([f"CREATE UNLOGGED TABLE {stg}.rc_result (name text, n bigint, seconds float8)"])
            for name, sql in sql_checks.items():
                t0 = time.monotonic()
                execute([*SESSION, f"INSERT INTO {stg}.rc_result (name, n) SELECT '{name}', n FROM ({sql}) q"])
                spent = round(time.monotonic() - t0, 1)
                actual = int(read_sql(f"SELECT n FROM {stg}.rc_result WHERE name = '{name}'").first()["n"])
                expected = cfg["expected"].get(name, {"value": 0, "basis": DESCRIPTIONS.get(name, "")})
                value = None if expected["value"] is None else int(expected["value"])
                results.append({"check": name, "expected": value, "actual": actual, "basis": expected["basis"],
                                "ok": value is None or actual == value, "seconds": spent})
                run.log("check", check=name, actual=actual, expected=value, seconds=spent)
            record["metrics"] = {c["check"]: c["actual"] for c in results}
    finally:
        if not keep_work_tables:
            execute(drop)
    with run.step("copies_and_reruns") as record:
        copy_rows = copies(spark, cdm, read_table)
        rerun = reruns(source)
        record["metrics"] = {"copies": copy_rows, "reruns": rerun}
    results.append({"check": "tables_whose_copies_differ", "expected": 0, "actual": sum(not r["ok"] for r in copy_rows),
                    "ok": all(r["ok"] for r in copy_rows), "seconds": None,
                    "basis": "fingerprint at build time = Parquet files = PostgreSQL table"})
    results.append({"check": "reruns_with_different_tables", "expected": 0, "actual": rerun["reruns_differ"],
                    "ok": rerun["reruns_differ"] == 0, "seconds": None,
                    "basis": f"{rerun['reruns_compared']} rebuild(s) compared with an earlier build from the same "
                             "code and inputs"})
    status = "PASS" if all(c["ok"] for c in results) else "FAIL"
    return {"status": status, "schema": cdm, "checks": results, "copies": copy_rows, "reruns": rerun}, run


def write_evidence(source: str, run: RunContext, result: dict[str, Any]) -> Path:
    passed = sum(c["ok"] for c in result["checks"])

    def expected_text(value: int | None) -> str:
        return "n/a" if value is None else f"{value:,}"

    lines = [
        f"# Reconciliation: `{result['schema']}` from `{source}`", "",
        f"Generated by `omop_lakehouse.quality.reconcile_cms` at {utc_now()} (UTC), overwritten on every run. Counts "
        "and fingerprints only. Synthetic data (CMS DE-SynPUF).", "",
        "| Item | Value |", "| --- | --- |",
        f"| Status | **{result['status']}** ({passed}/{len(result['checks'])} checks) |",
        f"| Run id | `{run.run_id}` (manifest `data/_runs/{run.run_id}.manifest.json`) |",
        f"| Code | package SHA-256 `{run.code_sha256[:16]}`; git HEAD at run time "
        f"`{(run.git_commit or 'unknown')[:12]}` |",
        "| Method | the claims ETL restated in PostgreSQL SQL from the specs, on the staging schema (COPY-loaded "
        "landing files) and the vocabulary tables, sharing only the key maps (CK-1); every CDM table compared row by "
        "row as multisets of row hashes (rows in one side only, both directions); expected values from earlier "
        "evidence; copies and reruns by fingerprint |", "",
        "| Check | Expected | Actual | Basis | Seconds | Result |", "| --- | ---: | ---: | --- | ---: | --- |"]
    lines += [f"| `{c['check']}` | {expected_text(c['expected'])} | {c['actual']:,} | {c['basis']} | "
              f"{'-' if c['seconds'] is None else c['seconds']} | "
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


def read_table_partitioned(spark: SparkSession, schema: str, table: str) -> DataFrame:
    """A CDM table over 8 JDBC connections split on its first column (the primary key; cdm_source has none)."""
    key = cdm_ddl.columns(schema, table)[0].name
    if table == "cdm_source" or not key.endswith("_id"):
        return jdbc.read_table(spark, schema, table)
    bounds = jdbc.read_query(spark, f"SELECT MIN({key}) AS lo, MAX({key}) AS hi FROM {schema}.{table}").first()
    if bounds["lo"] is None:
        return jdbc.read_table(spark, schema, table)
    url, props = jdbc.connection()
    return spark.read.jdbc(url, f"{schema}.{table}", column=key, lowerBound=int(bounds["lo"]),
                           upperBound=int(bounds["hi"]) + 1, numPartitions=8,
                           properties={**props, "fetchsize": "10000"})


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Reconcile the claims CDM with its source (second implementation).")
    parser.add_argument("--source", required=True)
    parser.add_argument("--keep-work-tables", action="store_true", help="leave rc_* in the staging schema")
    args = parser.parse_args(argv)
    spark = get_spark(f"reconcile_{args.source}", jdbc=True)
    result, run = run_reconcile(
        spark, args.source, execute=lambda statements: jdbc.execute(spark, statements),
        read_sql=lambda sql: jdbc.read_query(spark, sql),
        write_table=lambda df, schema, table: jdbc.write_table(df, schema, table, truncate_first=False),
        read_table=lambda schema, table: read_table_partitioned(spark, schema, table),
        keep_work_tables=args.keep_work_tables)
    for c in result["checks"]:
        verdict = ("PASS" if c["ok"] else "FAIL") if c["expected"] is not None else "INFO"
        expected = "n/a" if c["expected"] is None else f"{c['expected']:,}"
        print(f"{verdict}  {c['check']:<34} expected {expected:>11}  actual {c['actual']:>11,}")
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
