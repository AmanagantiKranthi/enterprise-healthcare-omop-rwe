-- Amazon Redshift version of sql/gold/rwe_t2dm.sql (ADR-008 AW-10): the same mart, one row per person of one
-- generation of the T2DM cohort, built from the CDM loaded into Redshift. Keep the two files in step: a change to the
-- mart's logic goes into both, and scripts/aws_redshift.py gold compares the two marts column by column.
--
-- Parameters, replaced by scripts/aws_redshift.py gold (OHDSI style): @cohort_id, @cdm, @results, @mart.
-- Runs as one Redshift Data API batch: one transaction and one session, so the temporary tables live until it ends.
--
-- Differences from the PostgreSQL version, all dialect only:
--   DISTINCT ON              -> ROW_NUMBER() ... WHERE rn = 1 (same ORDER BY)
--   count(*) FILTER (WHERE)  -> sum(CASE WHEN ... THEN 1 ELSE 0 END)
--   date - date, date +- n   -> DATEDIFF(day, ...), DATEADD(day, n, ...)
--   VALUES list in FROM      -> UNION ALL of SELECTs
--   CTEs of the INSERT       -> temporary tables
--   numeric (HbA1c %)        -> double precision: a bare NUMERIC in Redshift is NUMERIC(18,0) and would round 7.2 to 7
--   temp-table keys, indexes, ANALYZE and work_mem -> not used (Redshift does not enforce keys; the one-row-per-person
--                               rule is checked by the script after the build)
-- Descriptive only: no comparison group, no adjustment, no causal interpretation.

CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS gold.@mart (
    cohort_definition_id      integer          NOT NULL,
    person_id                 bigint           NOT NULL,
    index_date                date             NOT NULL,
    cohort_end_date           date             NOT NULL,
    followup_days             integer          NOT NULL,
    gender_concept_id         integer          NOT NULL,
    age_at_index              integer,
    index_visit_occurrence_id bigint,
    index_visit_concept_id    integer,
    index_visit_days          integer,
    admissions_after_index    integer          NOT NULL,
    days_to_next_admission    integer,
    died_in_followup          boolean          NOT NULL,
    hba1c_tests_total         integer          NOT NULL,
    hba1c_tests_followup      integer          NOT NULL,
    hba1c_tested_index_90d    boolean          NOT NULL,
    hba1c_index_pct           double precision,
    hba1c_last_pct            double precision,
    hba1c_any_ge_7_pct        boolean          NOT NULL,
    rx_a10_any                boolean          NOT NULL,
    rx_a10_index_visit        boolean          NOT NULL,
    rx_insulin                boolean          NOT NULL,
    rx_biguanide              boolean          NOT NULL,
    rx_sulfonylurea           boolean          NOT NULL,
    rx_dpp4                   boolean          NOT NULL,
    rx_glp1                   boolean          NOT NULL,
    rx_sglt2                  boolean          NOT NULL,
    rx_a10_other              boolean          NOT NULL,
    built_at                  timestamp        NOT NULL DEFAULT SYSDATE,
    PRIMARY KEY (cohort_definition_id, person_id)
)
DISTKEY (person_id)
SORTKEY (cohort_definition_id, person_id);

COMMENT ON TABLE gold.@mart IS
    'One row per person of a T2DM cohort generation; built by scripts/aws_redshift.py gold from sql/gold/rwe_t2dm_redshift.sql. Descriptive analytics only.';

DELETE FROM gold.@mart WHERE cohort_definition_id = @cohort_id;

CREATE TEMPORARY TABLE t2_cohort AS
SELECT subject_id AS person_id, cohort_start_date AS index_date, cohort_end_date
FROM @results.cohort
WHERE cohort_definition_id = @cohort_id;

-- the cohort's entry concept set (201826 Type 2 diabetes mellitus with valid descendants)
CREATE TEMPORARY TABLE t2_codes AS
SELECT 201826 AS concept_id
UNION
SELECT ca.descendant_concept_id
FROM vocab.concept_ancestor ca
JOIN vocab.concept c ON c.concept_id = ca.descendant_concept_id AND c.invalid_reason IS NULL
WHERE ca.ancestor_concept_id = 201826;

-- index event: the first T2DM condition record (lowest condition_occurrence_id) on the index date
CREATE TEMPORARY TABLE t2_index_event AS
SELECT person_id, visit_occurrence_id
FROM (
    SELECT co.person_id, co.visit_occurrence_id,
           ROW_NUMBER() OVER (PARTITION BY co.person_id ORDER BY co.condition_occurrence_id) AS rn
    FROM @cdm.condition_occurrence co
    JOIN t2_codes t ON t.concept_id = co.condition_concept_id
    JOIN t2_cohort k ON k.person_id = co.person_id AND co.condition_start_date = k.index_date
) ranked
WHERE rn = 1;

CREATE TEMPORARY TABLE t2_index_visit AS
SELECT e.person_id, v.visit_occurrence_id, v.visit_concept_id, v.visit_start_date, v.visit_end_date
FROM t2_index_event e
JOIN @cdm.visit_occurrence v ON v.visit_occurrence_id = e.visit_occurrence_id;

-- visits other than an index visit, starting in follow-up
CREATE TEMPORARY TABLE t2_later_visits AS
SELECT k.person_id, count(*) AS n, min(v.visit_start_date) AS first_start
FROM t2_cohort k
JOIN @cdm.visit_occurrence v
  ON v.person_id = k.person_id AND v.visit_start_date BETWEEN k.index_date AND k.cohort_end_date
WHERE NOT EXISTS (SELECT 1 FROM t2_index_event e WHERE e.visit_occurrence_id = v.visit_occurrence_id)
GROUP BY k.person_id;

CREATE TEMPORARY TABLE t2_deaths AS
SELECT DISTINCT k.person_id
FROM t2_cohort k
JOIN @cdm.death d ON d.person_id = k.person_id AND d.death_date BETWEEN k.index_date AND k.cohort_end_date;

-- Hemoglobin A1c/Hemoglobin.total in Blood: LOINC 4548-4, 4549-2, 17855-8, 17856-6, 59261-8, 62388-4, 71875-9,
-- in the observation period that contains the index date
CREATE TEMPORARY TABLE t2_hba1c AS
SELECT k.person_id, k.index_date, k.cohort_end_date, m.measurement_id, m.measurement_date,
       CASE WHEN m.unit_concept_id = 8554 THEN m.value_as_number END AS pct
FROM t2_cohort k
JOIN @cdm.measurement m ON m.person_id = k.person_id
JOIN @cdm.observation_period op
  ON op.person_id = k.person_id
 AND k.index_date BETWEEN op.observation_period_start_date AND op.observation_period_end_date
 AND m.measurement_date BETWEEN op.observation_period_start_date AND op.observation_period_end_date
WHERE m.measurement_concept_id IN (3004410, 3003309, 3007263, 3005673, 40762352, 40765129, 42869630);

-- the drug concepts under the ATC classes (vocabulary ATC)
CREATE TEMPORARY TABLE t2_atc AS
SELECT a.class, ca.descendant_concept_id AS concept_id
FROM (SELECT 'A10'::varchar(5) AS class, 21600712 AS concept_id
      UNION ALL SELECT 'A10A', 21600713
      UNION ALL SELECT 'A10BA', 21600745
      UNION ALL SELECT 'A10BB', 21600749
      UNION ALL SELECT 'A10BH', 21600783
      UNION ALL SELECT 'A10BJ', 1123618
      UNION ALL SELECT 'A10BK', 1123627) a
JOIN vocab.concept_ancestor ca ON ca.ancestor_concept_id = a.concept_id;

CREATE TEMPORARY TABLE t2_rx AS
SELECT k.person_id, de.drug_exposure_id, a.class,
       (de.visit_occurrence_id = iv.visit_occurrence_id) AS on_index_visit
FROM t2_cohort k
JOIN @cdm.drug_exposure de
  ON de.person_id = k.person_id AND de.drug_exposure_start_date BETWEEN k.index_date AND k.cohort_end_date
JOIN t2_atc a ON a.concept_id = de.drug_concept_id
LEFT JOIN t2_index_visit iv ON iv.person_id = k.person_id;

CREATE TEMPORARY TABLE t2_hba1c_person AS
SELECT person_id,
       count(*) AS n_total,
       sum(CASE WHEN measurement_date BETWEEN index_date AND cohort_end_date THEN 1 ELSE 0 END) AS n_followup,
       bool_or(measurement_date BETWEEN DATEADD(day, -90, index_date) AND DATEADD(day, 90, index_date)) AS tested_90d,
       bool_or(pct >= 7.0 AND measurement_date BETWEEN DATEADD(day, -90, index_date) AND cohort_end_date) AS any_ge_7
FROM t2_hba1c
GROUP BY person_id;

CREATE TEMPORARY TABLE t2_hba1c_index AS
SELECT person_id, pct
FROM (
    SELECT person_id, pct,
           ROW_NUMBER() OVER (PARTITION BY person_id
                              ORDER BY abs(DATEDIFF(day, index_date, measurement_date)), measurement_date,
                                       measurement_id) AS rn
    FROM t2_hba1c
    WHERE pct IS NOT NULL
      AND measurement_date BETWEEN DATEADD(day, -90, index_date) AND DATEADD(day, 90, index_date)
) ranked
WHERE rn = 1;

CREATE TEMPORARY TABLE t2_hba1c_last AS
SELECT person_id, pct
FROM (
    SELECT person_id, pct,
           ROW_NUMBER() OVER (PARTITION BY person_id ORDER BY measurement_date DESC, measurement_id DESC) AS rn
    FROM t2_hba1c
    WHERE pct IS NOT NULL AND measurement_date BETWEEN index_date AND cohort_end_date
) ranked
WHERE rn = 1;

-- one row per A10 drug exposure: which subclasses it falls under
CREATE TEMPORARY TABLE t2_rx_exposure AS
SELECT person_id, drug_exposure_id, bool_or(coalesce(on_index_visit, false)) AS on_index_visit,
       bool_or(class = 'A10A') AS insulin, bool_or(class = 'A10BA') AS biguanide,
       bool_or(class = 'A10BB') AS sulfonylurea, bool_or(class = 'A10BH') AS dpp4,
       bool_or(class = 'A10BJ') AS glp1, bool_or(class = 'A10BK') AS sglt2
FROM t2_rx
GROUP BY person_id, drug_exposure_id
HAVING bool_or(class = 'A10');

CREATE TEMPORARY TABLE t2_rx_person AS
SELECT person_id, bool_or(on_index_visit) AS index_visit, bool_or(insulin) AS insulin,
       bool_or(biguanide) AS biguanide, bool_or(sulfonylurea) AS sulfonylurea, bool_or(dpp4) AS dpp4,
       bool_or(glp1) AS glp1, bool_or(sglt2) AS sglt2,
       bool_or(NOT (insulin OR biguanide OR sulfonylurea OR dpp4 OR glp1 OR sglt2)) AS other
FROM t2_rx_exposure
GROUP BY person_id;

INSERT INTO gold.@mart (
    cohort_definition_id, person_id, index_date, cohort_end_date, followup_days, gender_concept_id, age_at_index,
    index_visit_occurrence_id, index_visit_concept_id, index_visit_days, admissions_after_index,
    days_to_next_admission, died_in_followup, hba1c_tests_total, hba1c_tests_followup, hba1c_tested_index_90d,
    hba1c_index_pct, hba1c_last_pct, hba1c_any_ge_7_pct, rx_a10_any, rx_a10_index_visit, rx_insulin, rx_biguanide,
    rx_sulfonylurea, rx_dpp4, rx_glp1, rx_sglt2, rx_a10_other)
SELECT @cohort_id,
       k.person_id,
       k.index_date,
       k.cohort_end_date,
       DATEDIFF(day, k.index_date, k.cohort_end_date),
       p.gender_concept_id,
       EXTRACT(YEAR FROM k.index_date)::integer - p.year_of_birth,
       iv.visit_occurrence_id,
       iv.visit_concept_id,
       DATEDIFF(day, iv.visit_start_date, iv.visit_end_date),
       coalesce(lv.n, 0),
       DATEDIFF(day, iv.visit_end_date, lv.first_start),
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
JOIN @cdm.person p ON p.person_id = k.person_id
LEFT JOIN t2_index_visit iv ON iv.person_id = k.person_id
LEFT JOIN t2_later_visits lv ON lv.person_id = k.person_id
LEFT JOIN t2_deaths d ON d.person_id = k.person_id
LEFT JOIN t2_hba1c_person h ON h.person_id = k.person_id
LEFT JOIN t2_hba1c_index hi ON hi.person_id = k.person_id
LEFT JOIN t2_hba1c_last hl ON hl.person_id = k.person_id
LEFT JOIN t2_rx_person r ON r.person_id = k.person_id;
