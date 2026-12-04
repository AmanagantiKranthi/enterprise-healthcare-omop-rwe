# DataQualityDashboard review: `cdm_mimic` (2026-12-04, Week 4)

Run: DataQualityDashboard 2.9.1 and Achilles 1.7.2 in the `omop-hades` image (`docker/hades/Dockerfile`), on
2026-12-04 13:52 UTC, on the 12 `cdm_mimic` tables built and reconciled in Week 4 with the Task 2b vocabulary (Athena
bundle with Cancer Modifier) (CDM_SOURCE, PERSON, OBSERVATION_PERIOD, VISIT_OCCURRENCE,
CONDITION_OCCURRENCE, PROCEDURE_OCCURRENCE, MEASUREMENT, OBSERVATION, DRUG_EXPOSURE, DEATH, CONDITION_ERA,
DRUG_ERA). Counts: `docs/evidence/dqd_cdm_mimic.md` (generated). This file is written by a person and explains every
failed check. Row-level drill-downs below were counted on the local Parquet copy of the CDM (counts only).

## Result

| Item | Value |
| --- | --- |
| DQD checks | 2,384: 1,154 passed, 38 failed (all over their threshold), 1,192 not applicable, 0 errors; DQD reports 98.41% passed |
| Achilles | 310 analyses, 9,675 result rows, 2,436 distribution rows; no result below the small-cell count 5; 21 s (DQD: 125 s) |
| Gate (Week 4 Task 8) | 0 errors; every failed check explained below with a classification and an action |
| Week 3 → Week 4 | 21 failed → 38 failed. Closed: the 7 completeness failures of empty tables (`measurePersonCompleteness` ×6, `measureConditionEraCompleteness`). New: 3 source-concept completeness, 2 unit plausibility, 1 quantity plausibility, 18 more date plausibility (the new tables' dates) |

Checks on the tables this ETL writes that passed include: the concept_id completeness of every event table
(`standardConceptRecordCompleteness`: condition 41 of 3,945 rows, 1.04%; procedure 3.93%; measurement 5,155 of
107,779, 4.78%; observation 0.00%; drug 3.39%; threshold 5% — the same numbers as the build evidence),
`measureConditionEraCompleteness` (closed by CONDITION_ERA), primary and foreign keys, required fields, standard and
valid concepts, concept domains, `plausibleAfterBirth`, `plausibleBeforeDeath`, `plausibleStartBeforeEnd` and
`withinVisitDates`.

## Failed checks

| # | Check (DQD numbering in the evidence) | Cause | Classification | Action |
| --- | --- | --- | --- | --- |
| 1 | `sourceConceptRecordCompleteness` on DRUG_EXPOSURE.drug_source_concept_id: 2,645 of 18,163 rows (14.56%), threshold 10% | 2,631 prescription rows have no NDC: 2,127 of them get a drug concept from the reviewed label map (decision DR-1) and 504 stay at 0; a label is not a vocabulary code, so their source concept is 0. 14 rows have an 11-digit NDC that is not in the vocabulary release | Source property + spec decision DR-1 | None. The NDC coverage is measured in `docs/evidence/mapping_rate_mimic_iv_demo.md`; drug_concept_id = 0 is 3.39% (passes) |
| 2 | `sourceConceptRecordCompleteness` on MEASUREMENT.measurement_source_concept_id: 107,727 of 107,779 rows (99.95%), threshold 10% | Every labevents row: lab `itemid`s are local MIMIC codes with no OMOP vocabulary. The standard LOINC target comes from the OHDSI/MIMIC custom map in SOURCE_TO_CONCEPT_MAP format (decision D1: no 2-billion custom concepts in the shared `vocab` schema), so the source concept is 0 by decision M-5. The 52 routed billing rows (51 from diagnoses, among them the 19 secondary-neoplasm rows now mapped to Cancer Modifier; 1 from procedures) have their source concept | Accepted spec decision (D1, M-5) | None now. Would close only with project-local 2-billion source concepts, which D1 rejected for a shared vocabulary schema |
| 3 | `sourceConceptRecordCompleteness` on OBSERVATION.observation_source_concept_id: 1,267 of 2,040 rows (62.11%), threshold 10% | 813 admission facts (insurance, marital status, language: local values) and 454 DRG rows (APR and HCFA codes as `drg_type:drg_code`, decision OB-4) have source concept 0 by the spec; the 773 routed billing rows have their source concept | Accepted spec decision (OB-1, OB-4, M-5) | None now. Mapping HCFA DRG codes to the DRG vocabulary is a possible spec 1.1.0 |
| 4 | `standardConceptRecordCompleteness` on VISIT_OCCURRENCE.admitted_from_concept_id: 19 of 275 rows (6.91%), threshold 5% | Unchanged from Week 3 (#8 there): four admission locations are 0 by spec decision | Accepted spec decision | As in Week 3: spec 1.1.0 if Visit-domain concepts are found |
| 5 | `standardConceptRecordCompleteness` on VISIT_OCCURRENCE.discharged_to_concept_id: 19 of 233 rows (8.15%), threshold 5% | Unchanged from Week 3 (#9): three discharge locations are 0 by spec decision; deaths are now in DEATH (31 rows) | Accepted spec decision | As #4 |
| 6 | `fkClass` on DRUG_STRENGTH.ingredient_concept_id: 3,587 of 2,966,568 rows (0.12%) | Unchanged from Week 3 (#10): vocabulary content, not ETL output. DRUG_ERA reads ingredients from CONCEPT_ANCESTOR, not DRUG_STRENGTH | Vocabulary content (third party) | None for the ETL |
| 7 | `plausibleUnitConceptIds` on MEASUREMENT concept 3009744 (MCHC [Mass/volume] by Automated count): 1,205 of 2,760 rows (43.66%) have a unit outside {8564, 8636, 8713}, threshold 5% | One lab item (51249) is recorded with two unit labels: `g/dL` (1,555 rows → 8713) and `%` (1,205 rows → 8554 percent). The values have the same scale (median 32.3 for `g/dL`, 33.1 for `%`; 5th–95th percentile 29.7–34.9 and 30.3–35.6), so `%` is a label variant of g/dL, not a different measurement. The ETL maps the unit as recorded (decision M-4) | Source property (unit label) | Candidate decision M-7 for spec 1.1.0: a reviewed per-item unit correction (51249 `%` → g/dL) in the custom map. Not applied: it changes a recorded value's meaning and needs review |
| 8 | `plausibleUnitConceptIds` on MEASUREMENT concept 3010189 (Epithelial cells [#/area] in Urine sediment by Microscopy high power field): 267 of 267 rows, threshold 5% | The source unit `#/hpf` maps to 8889 *cells per high power field* (`{cells}/[HPF]`, UCUM, standard). DQD's list for this concept has 8786 *per high power field* and 8765 *per low powered field*; 8889 means the same count per high power field | DQD threshold list (unit synonym) | None. 8889 is a valid standard unit with the right meaning; a remap to 8786 would only satisfy the list |
| 9–37 | `plausibleValueHigh` on every date of CONDITION_ERA (2), CONDITION_OCCURRENCE (4), DEATH (2), DRUG_ERA (2), DRUG_EXPOSURE (4), MEASUREMENT (2), OBSERVATION (2), OBSERVATION_PERIOD (2), PROCEDURE_OCCURRENCE (4), VISIT_OCCURRENCE (4) and PERSON.year_of_birth: 100% of rows after the run date | MIMIC-IV shifts every date into 2100–2200 for de-identification; decision P-2 keeps the shift (reversing it is not possible and not allowed). PROCEDURE end dates: only the 36 rows routed from diagnoses have one | Source property (accepted) | None. Stated in CDM_SOURCE.source_description; analyses use relative time (intervals, durations), never calendar years |
| 38 | `plausibleValueLow` on DRUG_EXPOSURE.quantity: 288 of 17,277 rows with a quantity (1.67%) are below 0.0000001, threshold 1% | All 288 are exactly 0: `prescriptions.form_val_disp` is recorded as `0`, a plain number, which decision DR-3 keeps | Source property + spec decision DR-3 | Candidate for spec 1.1.0: treat a recorded 0 as unknown (NULL) with the value kept in the source. Not applied without review |

## Notes

- 1,192 checks are "not applicable": DQD skips checks on tables and fields without records (for example
  DEVICE_EXPOSURE, SPECIMEN, NOTE, VISIT_DETAIL, which this ETL does not build).
- The concept_id completeness passes in every event table; the three source-concept failures (#1–#3) are the
  ones the Week 4 build evidence predicted (`docs/evidence/omop_cdm_mimic.md`, "Concept coverage").
- The vocabulary refresh of Task 2b (Athena bundle with Cancer Modifier) changed CONDITION_OCCURRENCE (3,958 → 3,945
  rows, concept_id 0 54 → 41) and MEASUREMENT (107,760 → 107,779); the run on the old vocabulary (2026-12-04 03:53
  UTC, commit `f1a772d`) had the same 38 failed checks, with the old row counts.
- Candidate spec changes from this review (M-7 unit correction, a quantity of 0 as NULL, DRG source concepts) are
  listed as open items in the Week 4 report; none changes a reconciled number until it is reviewed and approved.
