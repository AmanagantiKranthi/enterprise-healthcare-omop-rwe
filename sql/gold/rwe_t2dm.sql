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

INSERT INTO gold.:"mart" (
    cohort_definition_id, person_id, index_date, cohort_end_date, followup_days, gender_concept_id, age_at_index,
    index_visit_occurrence_id, index_visit_concept_id, index_visit_days, admissions_after_index,
    days_to_next_admission, died_in_followup, hba1c_tests_total, hba1c_tests_followup, hba1c_tested_index_90d,
    hba1c_index_pct, hba1c_last_pct, hba1c_any_ge_7_pct, rx_a10_any, rx_a10_index_visit, rx_insulin, rx_biguanide,
    rx_sulfonylurea, rx_dpp4, rx_glp1, rx_sglt2, rx_a10_other)
WITH cohort AS (
    SELECT subject_id AS person_id, cohort_start_date AS index_date, cohort_end_date
    FROM :"results".cohort
    WHERE cohort_definition_id = :cohort_id
), t2dm_codes AS (
    -- the cohort's entry concept set (201826 Type 2 diabetes mellitus with valid descendants)
    SELECT 201826 AS concept_id
    UNION
    SELECT ca.descendant_concept_id
    FROM vocab.concept_ancestor ca
    JOIN vocab.concept c ON c.concept_id = ca.descendant_concept_id AND c.invalid_reason IS NULL
    WHERE ca.ancestor_concept_id = 201826
), index_event AS (
    SELECT person_id, visit_occurrence_id
    FROM (
        SELECT co.person_id, co.visit_occurrence_id,
               ROW_NUMBER() OVER (PARTITION BY co.person_id ORDER BY co.condition_occurrence_id) AS rn
        FROM :"cdm".condition_occurrence co
        JOIN t2dm_codes t ON t.concept_id = co.condition_concept_id
        JOIN cohort k ON k.person_id = co.person_id AND co.condition_start_date = k.index_date
    ) x
    WHERE rn = 1
), index_visit AS (
    SELECT k.person_id, v.visit_occurrence_id, v.visit_concept_id, v.visit_start_date, v.visit_end_date
    FROM cohort k
    JOIN index_event e ON e.person_id = k.person_id
    JOIN :"cdm".visit_occurrence v ON v.visit_occurrence_id = e.visit_occurrence_id
), later_visits AS (
    SELECT k.person_id, count(*) AS n, min(v.visit_start_date) AS first_start
    FROM cohort k
    JOIN :"cdm".visit_occurrence v
      ON v.person_id = k.person_id AND v.visit_start_date BETWEEN k.index_date AND k.cohort_end_date
    LEFT JOIN index_event e ON e.visit_occurrence_id = v.visit_occurrence_id
    WHERE e.visit_occurrence_id IS NULL
    GROUP BY k.person_id
), deaths AS (
    SELECT DISTINCT k.person_id
    FROM cohort k
    JOIN :"cdm".death d ON d.person_id = k.person_id AND d.death_date BETWEEN k.index_date AND k.cohort_end_date
), hba1c AS (
    -- Hemoglobin A1c/Hemoglobin.total in Blood: LOINC 4548-4, 4549-2, 17855-8, 17856-6, 59261-8, 62388-4, 71875-9
    SELECT k.person_id, k.index_date, k.cohort_end_date, m.measurement_id, m.measurement_date,
           CASE WHEN m.unit_concept_id = 8554 THEN m.value_as_number END AS pct
    FROM cohort k
    JOIN :"cdm".measurement m ON m.person_id = k.person_id
    JOIN :"cdm".observation_period op
      ON op.person_id = k.person_id
     AND k.index_date BETWEEN op.observation_period_start_date AND op.observation_period_end_date
     AND m.measurement_date BETWEEN op.observation_period_start_date AND op.observation_period_end_date
    WHERE m.measurement_concept_id IN (3004410, 3003309, 3007263, 3005673, 40762352, 40765129, 42869630)
), hba1c_person AS (
    SELECT person_id,
           count(*) AS n_total,
           count(*) FILTER (WHERE measurement_date BETWEEN index_date AND cohort_end_date) AS n_followup,
           bool_or(measurement_date BETWEEN index_date - 90 AND index_date + 90) AS tested_90d,
           bool_or(pct >= 7.0 AND measurement_date BETWEEN index_date - 90 AND cohort_end_date) AS any_ge_7
    FROM hba1c
    GROUP BY person_id
), hba1c_index AS (
    SELECT person_id, pct
    FROM (
        SELECT person_id, pct,
               ROW_NUMBER() OVER (PARTITION BY person_id
                                  ORDER BY abs(measurement_date - index_date), measurement_date, measurement_id) AS rn
        FROM hba1c
        WHERE pct IS NOT NULL AND measurement_date BETWEEN index_date - 90 AND index_date + 90
    ) x
    WHERE rn = 1
), hba1c_last AS (
    SELECT person_id, pct
    FROM (
        SELECT person_id, pct,
               ROW_NUMBER() OVER (PARTITION BY person_id ORDER BY measurement_date DESC, measurement_id DESC) AS rn
        FROM hba1c
        WHERE pct IS NOT NULL AND measurement_date BETWEEN index_date AND cohort_end_date
    ) x
    WHERE rn = 1
), atc (class, concept_id) AS (
    -- ATC classes (vocabulary ATC); scripts/rwe_t2dm.py check verifies every id against vocab.concept
    VALUES ('A10', 21600712), ('A10A', 21600713), ('A10BA', 21600745), ('A10BB', 21600749),
           ('A10BH', 21600783), ('A10BJ', 1123618), ('A10BK', 1123627)
), rx AS (
    SELECT k.person_id, de.drug_exposure_id, a.class,
           (de.visit_occurrence_id = iv.visit_occurrence_id) AS on_index_visit
    FROM cohort k
    JOIN :"cdm".drug_exposure de
      ON de.person_id = k.person_id AND de.drug_exposure_start_date BETWEEN k.index_date AND k.cohort_end_date
    JOIN vocab.concept_ancestor ca ON ca.descendant_concept_id = de.drug_concept_id
    JOIN atc a ON a.concept_id = ca.ancestor_concept_id
    LEFT JOIN index_visit iv ON iv.person_id = k.person_id
), rx_exposure AS (
    -- one row per A10 drug exposure: which subclasses it falls under
    SELECT person_id, drug_exposure_id, bool_or(coalesce(on_index_visit, false)) AS on_index_visit,
           bool_or(class = 'A10A') AS insulin, bool_or(class = 'A10BA') AS biguanide,
           bool_or(class = 'A10BB') AS sulfonylurea, bool_or(class = 'A10BH') AS dpp4,
           bool_or(class = 'A10BJ') AS glp1, bool_or(class = 'A10BK') AS sglt2
    FROM rx
    WHERE drug_exposure_id IN (SELECT drug_exposure_id FROM rx WHERE class = 'A10')
    GROUP BY person_id, drug_exposure_id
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
FROM cohort k
JOIN :"cdm".person p ON p.person_id = k.person_id
LEFT JOIN index_visit iv ON iv.person_id = k.person_id
LEFT JOIN later_visits lv ON lv.person_id = k.person_id
LEFT JOIN deaths d ON d.person_id = k.person_id
LEFT JOIN hba1c_person h ON h.person_id = k.person_id
LEFT JOIN hba1c_index hi ON hi.person_id = k.person_id
LEFT JOIN hba1c_last hl ON hl.person_id = k.person_id
LEFT JOIN rx_person r ON r.person_id = k.person_id;

COMMIT;
