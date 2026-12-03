# DataQualityDashboard review: `cdm_mimic` (2026-12-03)

Run: DataQualityDashboard 2.9.1 and Achilles 1.7.2 in the `omop-hades` image (`docker/hades/Dockerfile`), on the
`cdm_mimic` tables built and reconciled in Week 3 (PERSON, VISIT_OCCURRENCE, CONDITION_OCCURRENCE, OBSERVATION_PERIOD,
CDM_SOURCE). Counts: `docs/evidence/dqd_cdm_mimic.md` (generated). This file is written by a person and explains every
failed check.

## Result

| Item | Value |
| --- | --- |
| DQD checks | 2,384: 727 passed, 21 failed (all over their threshold), 1,636 not applicable (empty tables and fields), 0 errors; DQD reports 99.12% passed |
| Achilles | 231 analyses, 951 result rows, 151 distribution rows; no result below the small-cell count 5 |
| Gate (Week 3 Task 6) | 0 errors; every failed check explained below with a classification and an action |

Checks on the five tables this ETL writes that passed include: primary keys (4), foreign keys (22), required fields
(28), standard and valid concepts (12), domain of concept fields (12), `plausibleAfterBirth` (10),
`plausibleStartBeforeEnd` (6), `withinVisitDates`, `measureObservationPeriodOverlap`, and the condition mapping rate:
`standardConceptRecordCompleteness` on `condition_concept_id` = 54 rows, 1.36% (threshold 5%), the same number as the
Week 2 projection and the Week 3 reconciliation; `sourceConceptRecordCompleteness` on `condition_source_concept_id` = 0
rows.

## Failed checks

| # | Check (DQD numbering in the evidence) | Cause | Classification | Action |
| --- | --- | --- | --- | --- |
| 1–7 | `measurePersonCompleteness` on CONDITION_ERA, DRUG_ERA, DRUG_EXPOSURE, MEASUREMENT, OBSERVATION, PROCEDURE_OCCURRENCE (100% of persons without a record, threshold 95%); `measureConditionEraCompleteness` (persons with conditions but no condition era) | These tables are empty: the Week 3 scope is the five tables above | ETL scope (expected) | Clears table by table: OBSERVATION spec (744 diagnosis rows routed to Observation) is the Week 3 stretch; CONDITION_ERA from the OHDSI era rules; MEASUREMENT (labevents), DRUG_EXPOSURE (prescriptions), PROCEDURE_OCCURRENCE (procedures_icd + 36 routed diagnosis rows) in the next weeks |
| 8 | `standardConceptRecordCompleteness` on VISIT_OCCURRENCE.admitted_from_concept_id: 19 of 275 rows (6.91%), threshold 5% | Admission locations INFORMATION NOT AVAILABLE, PACU, PROCEDURE SITE and WALK-IN/SELF REFERRAL are 0 by spec decision (`unmapped_to_zero`). The OHDSI MIMIC reference targets for two of them are not Visit-domain concepts in the vocabulary release (validator: SNOMED Observation, LOINC Meas Value) | Accepted spec decision, visible on purpose | None now. If a Visit-domain concept is found (Athena / Usagi search), change the spec (1.1.0) with owner review |
| 9 | `standardConceptRecordCompleteness` on VISIT_OCCURRENCE.discharged_to_concept_id: 19 of 233 rows with a discharge location (8.15%), threshold 5% | AGAINST ADVICE, DIED and OTHER FACILITY are 0 by spec decision; their reference targets are Observation-domain concepts (DIED: non-standard, updated). A death belongs in DEATH, not in discharged_to | Accepted spec decision | Same as #8; the DEATH table (from `deathtime` / `dod`) will record deaths |
| 10 | `fkClass` on DRUG_STRENGTH.ingredient_concept_id: 3,587 of 2,966,568 rows (0.12%) | DRUG_STRENGTH is a vocabulary table (schema `vocab`, Athena v5.0 29-AUG-26), not ETL output; DQD checks it because it is not in its default exclusion list. Some ingredient columns point at concepts whose class is not Ingredient | Vocabulary content (third party) | None for the ETL. Re-check when DRUG_EXPOSURE and DRUG_ERA are built, which read DRUG_STRENGTH |
| 11–21 | `plausibleValueHigh` on every date of CONDITION_OCCURRENCE (4), VISIT_OCCURRENCE (4), OBSERVATION_PERIOD (2) and PERSON.year_of_birth: 100% of rows after the run date | MIMIC-IV shifts every date into 2100–2200 for de-identification; decision P-2 keeps the shift (reversing it is not possible and not allowed) | Source property (accepted) | None. Stated in CDM_SOURCE.source_description; analyses use relative time (intervals, durations), never calendar years |

## Notes

- 1,636 checks are "not applicable": DQD skips checks on tables and fields without records.
- The first DQD run (same day) ended with 46 errors because DQD looks for COHORT and COHORT_DEFINITION in the results
  schema by default; the CDM DDL creates them in `cdm_mimic`. `ohdsi/dqd/run_dqd.R` passes
  `cohortDatabaseSchema = cdm`; the rerun has 0 errors.
- DQD reports `plausibleDuringLife`, `plausibleTemporalAfter` and `plausibleGender` as deprecated (replaced by
  `plausibleBeforeDeath`, `plausibleAfterBirth`/`plausibleStartBeforeEnd`, `plausibleGenderUseDescendants`); both the
  old and the new checks ran and passed.
