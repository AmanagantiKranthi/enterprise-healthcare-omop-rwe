-- Second implementation of config/cohorts/t2dm.json for scripts/cohorts.py check, written for this project from the
-- definition's text, not from WebAPI's SQL (sql/cohorts/t2dm.sql). Returns (person_id, cohort_start_date,
-- cohort_end_date), compared row by row with the source's cohort table. CDM tables are written @cdm.<table>, and
-- scripts/cohorts.py puts the source's CDM schema there.
--   Entry: the first CONDITION_OCCURRENCE per person of Type 2 diabetes mellitus (201826 and descendants), kept only
--          if it falls inside an observation period. "Descendants" = the concept and its descendants that are valid
--          (concept.invalid_reason IS NULL), the meaning of a concept set item with "include descendants".
--   Inclusion: no Type 1 diabetes mellitus (201254 and descendants) starting on or before the index date inside the
--          same observation period.
--   Exit: end of that observation period.
WITH t2dm AS (
    -- concept set item with descendants: the concept itself, and its valid descendants
    SELECT 201826 AS concept_id
    UNION
    SELECT ca.descendant_concept_id
    FROM vocab.concept_ancestor ca
    JOIN vocab.concept c ON c.concept_id = ca.descendant_concept_id AND c.invalid_reason IS NULL
    WHERE ca.ancestor_concept_id = 201826
), t1dm AS (
    SELECT 201254 AS concept_id
    UNION
    SELECT ca.descendant_concept_id
    FROM vocab.concept_ancestor ca
    JOIN vocab.concept c ON c.concept_id = ca.descendant_concept_id AND c.invalid_reason IS NULL
    WHERE ca.ancestor_concept_id = 201254
), first_event AS (
    SELECT person_id, condition_start_date AS index_date
    FROM (
        SELECT co.person_id, co.condition_start_date,
               ROW_NUMBER() OVER (PARTITION BY co.person_id
                                  ORDER BY co.condition_start_date, co.condition_occurrence_id) AS rn
        FROM @cdm.condition_occurrence co
        JOIN t2dm ON t2dm.concept_id = co.condition_concept_id
    ) ordered
    WHERE rn = 1
), entry AS (
    SELECT f.person_id, f.index_date,
           op.observation_period_start_date AS op_start, op.observation_period_end_date AS op_end
    FROM first_event f
    JOIN @cdm.observation_period op
      ON op.person_id = f.person_id
     AND f.index_date BETWEEN op.observation_period_start_date AND op.observation_period_end_date
)
SELECT e.person_id, e.index_date AS cohort_start_date, e.op_end AS cohort_end_date
FROM entry e
WHERE NOT EXISTS (
    SELECT 1
    FROM @cdm.condition_occurrence c
    JOIN t1dm ON t1dm.concept_id = c.condition_concept_id
    WHERE c.person_id = e.person_id
      AND c.condition_start_date <= e.index_date
      AND c.condition_start_date BETWEEN e.op_start AND e.op_end
)
