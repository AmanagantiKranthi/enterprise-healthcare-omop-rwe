-- Gold mart gold.<mart>: one row per person of one generation of the T2DM cohort (config/cohorts/t2dm.json, the
-- source's cohort table), with the follow-up, visit, HbA1c and antidiabetic-medication facts used by the descriptive
-- RWE report (scripts/rwe_t2dm.py, docs/analysis/rwe_t2dm.md).
--
-- psql variables, set by scripts/rwe_t2dm.py build:
--   cohort_id  the WebAPI cohort definition id
--   cdm        the source's CDM schema (cdm_mimic, cdm_synpuf)
--   results    the source's results schema with the cohort table (results, results_synpuf)
--   mart       the mart table in schema gold (t2dm_patient for MIMIC, t2dm_patient_synpuf for SYNPUF)
-- By hand: psql -v ON_ERROR_STOP=1 -v cohort_id=<id> -v cdm=cdm_mimic -v results=results -v mart=t2dm_patient
--          -f sql/gold/rwe_t2dm.sql
-- Idempotent: the rows of this cohort definition are replaced in one transaction.
-- Staged in temporary tables (dropped at commit), each with a key or index and fresh statistics: as one statement
-- with common table expressions, the 67,667-person SYNPUF cohort ran for more than 80 minutes (2026-12-05;
-- materialized CTEs carry no statistics or indexes, and every drug exposure was expanded over concept_ancestor).
--
-- Windows (all dates; MIMIC-IV dates are shifted per patient, only intervals are meaningful there):
--   follow-up   index_date .. cohort_end_date (end of the observation period, the cohort's exit)
--   index ±90   index_date - 90 .. index_date + 90 (HbA1c around the index date)
-- Descriptive only: no comparison group, no adjustment, no causal interpretation.

BEGIN;

CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS gold.:"mart" (
    cohort_definition_id      integer     NOT NULL,
    person_id                 bigint      NOT NULL,
    index_date                date        NOT NULL,
    cohort_end_date           date        NOT NULL,
    followup_days             integer     NOT NULL,
    gender_concept_id         integer     NOT NULL,
    age_at_index              integer,
    index_visit_occurrence_id bigint,
    index_visit_concept_id    integer,
    index_visit_days          integer,
    admissions_after_index    integer     NOT NULL,
    days_to_next_admission    integer,
    died_in_followup          boolean     NOT NULL,
    hba1c_tests_total         integer     NOT NULL,
    hba1c_tests_followup      integer     NOT NULL,
    hba1c_tested_index_90d    boolean     NOT NULL,
    hba1c_index_pct           numeric,
    hba1c_last_pct            numeric,
    hba1c_any_ge_7_pct        boolean     NOT NULL,
    rx_a10_any                boolean     NOT NULL,
    rx_a10_index_visit        boolean     NOT NULL,
    rx_insulin                boolean     NOT NULL,
    rx_biguanide              boolean     NOT NULL,
    rx_sulfonylurea           boolean     NOT NULL,
    rx_dpp4                   boolean     NOT NULL,
    rx_glp1                   boolean     NOT NULL,
    rx_sglt2                  boolean     NOT NULL,
    rx_a10_other              boolean     NOT NULL,
    built_at                  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (cohort_definition_id, person_id)
);

COMMENT ON TABLE gold.:"mart" IS
    'One row per person of a T2DM cohort generation (the source''s cohort table); built by scripts/rwe_t2dm.py from sql/gold/rwe_t2dm.sql. Descriptive analytics only.';
COMMENT ON COLUMN gold.:"mart".followup_days IS 'cohort_end_date - index_date (days)';
COMMENT ON COLUMN gold.:"mart".index_visit_occurrence_id IS 'Visit of the first T2DM condition record on the index date';
COMMENT ON COLUMN gold.:"mart".admissions_after_index IS 'Visits other than the index visit starting from index_date to cohort_end_date';
COMMENT ON COLUMN gold.:"mart".days_to_next_admission IS 'First later visit start - index visit end (days); NULL if none in follow-up';
COMMENT ON COLUMN gold.:"mart".hba1c_tests_total IS 'HbA1c measurements (7 LOINC concepts, any unit) in the observation period';
COMMENT ON COLUMN gold.:"mart".hba1c_index_pct IS 'HbA1c value in % (unit 8554) closest to index_date within ±90 days';
COMMENT ON COLUMN gold.:"mart".hba1c_last_pct IS 'Last HbA1c value in % (unit 8554) in follow-up';
COMMENT ON COLUMN gold.:"mart".hba1c_any_ge_7_pct IS 'Any HbA1c value in % >= 7.0 from index_date - 90 to cohort_end_date';
COMMENT ON COLUMN gold.:"mart".rx_a10_any IS 'Any drug_exposure in follow-up under ATC A10 (drugs used in diabetes)';
COMMENT ON COLUMN gold.:"mart".rx_a10_other IS 'A10 drug not under A10A, A10BA, A10BB, A10BH, A10BJ or A10BK';

DELETE FROM gold.:"mart" WHERE cohort_definition_id = :cohort_id;

SET LOCAL work_mem = '64MB';

CREATE TEMPORARY TABLE t2_cohort ON COMMIT DROP AS
SELECT subject_id AS person_id, cohort_start_date AS index_date, cohort_end_date
FROM :"results".cohort
WHERE cohort_definition_id = :cohort_id;
ALTER TABLE t2_cohort ADD PRIMARY KEY (person_id);  -- one entry per person (first event); fails loudly otherwise
ANALYZE t2_cohort;

-- the cohort's entry concept set (201826 Type 2 diabetes mellitus with valid descendants)
CREATE TEMPORARY TABLE t2_codes ON COMMIT DROP AS
SELECT 201826 AS concept_id
UNION
SELECT ca.descendant_concept_id
FROM vocab.concept_ancestor ca
JOIN vocab.concept c ON c.concept_id = ca.descendant_concept_id AND c.invalid_reason IS NULL
WHERE ca.ancestor_concept_id = 201826;
ALTER TABLE t2_codes ADD PRIMARY KEY (concept_id);
ANALYZE t2_codes;

-- index event: the first T2DM condition record (lowest condition_occurrence_id) on the index date
CREATE TEMPORARY TABLE t2_index_event ON COMMIT DROP AS
SELECT DISTINCT ON (co.person_id) co.person_id, co.visit_occurrence_id
FROM :"cdm".condition_occurrence co
JOIN t2_codes t ON t.concept_id = co.condition_concept_id
JOIN t2_cohort k ON k.person_id = co.person_id AND co.condition_start_date = k.index_date
ORDER BY co.person_id, co.condition_occurrence_id;
ALTER TABLE t2_index_event ADD PRIMARY KEY (person_id);
CREATE INDEX ON t2_index_event (visit_occurrence_id);
ANALYZE t2_index_event;

CREATE TEMPORARY TABLE t2_index_visit ON COMMIT DROP AS
SELECT e.person_id, v.visit_occurrence_id, v.visit_concept_id, v.visit_start_date, v.visit_end_date
FROM t2_index_event e
JOIN :"cdm".visit_occurrence v ON v.visit_occurrence_id = e.visit_occurrence_id;
ALTER TABLE t2_index_visit ADD PRIMARY KEY (person_id);
ANALYZE t2_index_visit;

-- visits other than an index visit, starting in follow-up
CREATE TEMPORARY TABLE t2_later_visits ON COMMIT DROP AS
SELECT k.person_id, count(*) AS n, min(v.visit_start_date) AS first_start
FROM t2_cohort k
JOIN :"cdm".visit_occurrence v
  ON v.person_id = k.person_id AND v.visit_start_date BETWEEN k.index_date AND k.cohort_end_date
WHERE NOT EXISTS (SELECT 1 FROM t2_index_event e WHERE e.visit_occurrence_id = v.visit_occurrence_id)
GROUP BY k.person_id;
ALTER TABLE t2_later_visits ADD PRIMARY KEY (person_id);
ANALYZE t2_later_visits;

CREATE TEMPORARY TABLE t2_deaths ON COMMIT DROP AS
SELECT DISTINCT k.person_id
FROM t2_cohort k
JOIN :"cdm".death d ON d.person_id = k.person_id AND d.death_date BETWEEN k.index_date AND k.cohort_end_date;
ALTER TABLE t2_deaths ADD PRIMARY KEY (person_id);
ANALYZE t2_deaths;

-- Hemoglobin A1c/Hemoglobin.total in Blood: LOINC 4548-4, 4549-2, 17855-8, 17856-6, 59261-8, 62388-4, 71875-9,
-- in the observation period that contains the index date
CREATE TEMPORARY TABLE t2_hba1c ON COMMIT DROP AS
SELECT k.person_id, k.index_date, k.cohort_end_date, m.measurement_id, m.measurement_date,
       CASE WHEN m.unit_concept_id = 8554 THEN m.value_as_number END AS pct
FROM t2_cohort k
JOIN :"cdm".measurement m ON m.person_id = k.person_id
JOIN :"cdm".observation_period op
  ON op.person_id = k.person_id
 AND k.index_date BETWEEN op.observation_period_start_date AND op.observation_period_end_date
 AND m.measurement_date BETWEEN op.observation_period_start_date AND op.observation_period_end_date
WHERE m.measurement_concept_id IN (3004410, 3003309, 3007263, 3005673, 40762352, 40765129, 42869630);
CREATE INDEX ON t2_hba1c (person_id);
ANALYZE t2_hba1c;

-- the drug concepts under the ATC classes (vocabulary ATC); scripts/rwe_t2dm.py check verifies every id against
-- vocab.concept
CREATE TEMPORARY TABLE t2_atc ON COMMIT DROP AS
SELECT a.class, ca.descendant_concept_id AS concept_id
FROM (VALUES ('A10', 21600712), ('A10A', 21600713), ('A10BA', 21600745), ('A10BB', 21600749),
             ('A10BH', 21600783), ('A10BJ', 1123618), ('A10BK', 1123627)) AS a (class, concept_id)
JOIN vocab.concept_ancestor ca ON ca.ancestor_concept_id = a.concept_id;
CREATE INDEX ON t2_atc (concept_id);
ANALYZE t2_atc;

CREATE TEMPORARY TABLE t2_rx ON COMMIT DROP AS
SELECT k.person_id, de.drug_exposure_id, a.class,
       (de.visit_occurrence_id = iv.visit_occurrence_id) AS on_index_visit
FROM t2_cohort k
JOIN :"cdm".drug_exposure de
  ON de.person_id = k.person_id AND de.drug_exposure_start_date BETWEEN k.index_date AND k.cohort_end_date
JOIN t2_atc a ON a.concept_id = de.drug_concept_id
LEFT JOIN t2_index_visit iv ON iv.person_id = k.person_id;
CREATE INDEX ON t2_rx (drug_exposure_id);
ANALYZE t2_rx;

INSERT INTO gold.:"mart" (
    cohort_definition_id, person_id, index_date, cohort_end_date, followup_days, gender_concept_id, age_at_index,
    index_visit_occurrence_id, index_visit_concept_id, index_visit_days, admissions_after_index,
    days_to_next_admission, died_in_followup, hba1c_tests_total, hba1c_tests_followup, hba1c_tested_index_90d,
    hba1c_index_pct, hba1c_last_pct, hba1c_any_ge_7_pct, rx_a10_any, rx_a10_index_visit, rx_insulin, rx_biguanide,
    rx_sulfonylurea, rx_dpp4, rx_glp1, rx_sglt2, rx_a10_other)
WITH hba1c_person AS (
    SELECT person_id,
           count(*) AS n_total,
           count(*) FILTER (WHERE measurement_date BETWEEN index_date AND cohort_end_date) AS n_followup,
           bool_or(measurement_date BETWEEN index_date - 90 AND index_date + 90) AS tested_90d,
           bool_or(pct >= 7.0 AND measurement_date BETWEEN index_date - 90 AND cohort_end_date) AS any_ge_7
    FROM t2_hba1c
    GROUP BY person_id
), hba1c_index AS (
    SELECT DISTINCT ON (person_id) person_id, pct
    FROM t2_hba1c
    WHERE pct IS NOT NULL AND measurement_date BETWEEN index_date - 90 AND index_date + 90
    ORDER BY person_id, abs(measurement_date - index_date), measurement_date, measurement_id
), hba1c_last AS (
    SELECT DISTINCT ON (person_id) person_id, pct
    FROM t2_hba1c
    WHERE pct IS NOT NULL AND measurement_date BETWEEN index_date AND cohort_end_date
    ORDER BY person_id, measurement_date DESC, measurement_id DESC
), rx_exposure AS (
    -- one row per A10 drug exposure: which subclasses it falls under
    SELECT person_id, drug_exposure_id, bool_or(coalesce(on_index_visit, false)) AS on_index_visit,
           bool_or(class = 'A10A') AS insulin, bool_or(class = 'A10BA') AS biguanide,
           bool_or(class = 'A10BB') AS sulfonylurea, bool_or(class = 'A10BH') AS dpp4,
           bool_or(class = 'A10BJ') AS glp1, bool_or(class = 'A10BK') AS sglt2
    FROM t2_rx
    GROUP BY person_id, drug_exposure_id
    HAVING bool_or(class = 'A10')
), rx_person AS (
    SELECT person_id, bool_or(on_index_visit) AS index_visit, bool_or(insulin) AS insulin,
           bool_or(biguanide) AS biguanide, bool_or(sulfonylurea) AS sulfonylurea, bool_or(dpp4) AS dpp4,
           bool_or(glp1) AS glp1, bool_or(sglt2) AS sglt2,
           bool_or(NOT (insulin OR biguanide OR sulfonylurea OR dpp4 OR glp1 OR sglt2)) AS other
    FROM rx_exposure
    GROUP BY person_id
)
SELECT :cohort_id,
       k.person_id,
       k.index_date,
       k.cohort_end_date,
       k.cohort_end_date - k.index_date,
       p.gender_concept_id,
       EXTRACT(YEAR FROM k.index_date)::integer - p.year_of_birth,
       iv.visit_occurrence_id,
       iv.visit_concept_id,
       iv.visit_end_date - iv.visit_start_date,
       coalesce(lv.n, 0),
       lv.first_start - iv.visit_end_date,
       d.person_id IS NOT NULL,
       coalesce(h.n_total, 0),
       coalesce(h.n_followup, 0),
       coalesce(h.tested_90d, false),
       hi.pct,
       hl.pct,
       coalesce(h.any_ge_7, false),
       r.person_id IS NOT NULL,
       coalesce(r.index_visit, false),
       coalesce(r.insulin, false),
       coalesce(r.biguanide, false),
       coalesce(r.sulfonylurea, false),
       coalesce(r.dpp4, false),
       coalesce(r.glp1, false),
       coalesce(r.sglt2, false),
       coalesce(r.other, false)
FROM t2_cohort k
JOIN :"cdm".person p ON p.person_id = k.person_id
LEFT JOIN t2_index_visit iv ON iv.person_id = k.person_id
LEFT JOIN t2_later_visits lv ON lv.person_id = k.person_id
LEFT JOIN t2_deaths d ON d.person_id = k.person_id
LEFT JOIN hba1c_person h ON h.person_id = k.person_id
LEFT JOIN hba1c_index hi ON hi.person_id = k.person_id
LEFT JOIN hba1c_last hl ON hl.person_id = k.person_id
LEFT JOIN rx_person r ON r.person_id = k.person_id;

COMMIT;
