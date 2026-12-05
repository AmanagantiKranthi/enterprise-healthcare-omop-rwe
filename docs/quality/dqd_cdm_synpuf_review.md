# DataQualityDashboard review: `cdm_synpuf` (2026-12-05, Week 6)

Run: DataQualityDashboard 2.9.1 and Achilles 1.7.2 in the `omop-hades` image (`docker/hades/Dockerfile`), on
2026-12-05 06:35 UTC, on the 16 `cdm_synpuf` tables of the claims ETL (ADR-007; build run
`20261205T054943Z-20a01c11` at commit `872fe82`, observation periods by decision CO-1 1.1.0), after the SQL
reconciliation (20/20) and the constraints (23 primary keys, 49 indices, 156 foreign keys, all validated). Source:
CMS DE-SynPUF Sample 1, synthetic data. Counts: `docs/evidence/dqd_cdm_synpuf.md` (generated). This file is written
by a person and explains every failed check. Row-level drill-downs below were counted on the local Parquet copy of
the CDM (counts only).

## Result

| Item | Value |
| --- | --- |
| DQD checks | 2,384: 2,225 passed, 159 failed (all over their threshold), 995 not applicable, 0 errors; DQD reports 93.33% passed |
| Achilles | 350 analyses, 1,404,314 result rows, 112,325 distribution rows; no result below the small-cell count 5; 484 s (DQD: 1,082 s) |
| Gate | 0 errors; every failed check explained below with a classification and an action |
| First run → this run | 161 failed → 159. The first run (2026-12-05 04:55 UTC, CO-1 1.0.0) also failed `plausibleBeforeDeath` and `plausibleDuringLife` on OBSERVATION_PERIOD.observation_period_end_date: 624 of 5,637 periods of persons who died ended more than 60 days after death. That was an ETL defect, fixed by CO-1 1.1.0 (below); now 0 of 5,670. The other 159 failed checks have the same counts in both runs |

Checks on the tables this ETL writes that passed include: the concept_id completeness of every other event table
(`standardConceptRecordCompleteness`: condition 9,674 of 16,092,043 rows, 0.06%; drug 24,441 of 6,044,472, 0.40%;
visit, device, measurement and observation 0; threshold 5% — the numbers of the build evidence), every primary and
foreign key check, required fields, standard and valid concepts, concept domains, `plausibleAfterBirth`,
`plausibleBeforeDeath` and `plausibleDuringLife` on every event table, `plausibleStartBeforeEnd`,
`plausibleTemporalAfter`, `withinVisitDates`, `measureObservationPeriodOverlap` and `measureConditionEraCompleteness`.

## The defect this review found: observation periods after death (fixed)

CO-1 1.0.0 united enrollment years with the visits and the drug exposures' full supply intervals. A drug exposure's
end date is not in the source: it is the dispensing date plus the days supply minus 1 (decision CD-1). Every one of
the 624 periods that ended more than 60 days after death was extended by such an end date; no visit and no
dispensing date of any person lies after the death date. The same rule let 21,910 of 123,566 periods run past
2010-12-31, the end of the data. CO-1 1.1.0 (spec `observation_period` 1.1.0, ADR-007) adds the dispensing date of a
drug exposure instead, as the ETL-CMS Python ETL does (`SRVC_DT`). Result: 124,671 periods for 116,284 persons, none
ends after death; 61,171 drug exposures (1.0%) now have a supply that runs past the end of their period, which is
normal for claims (a fill shortly before death, the end of enrollment or the end of the data). The build gate
checks that a drug exposure starts inside a period; the 14 other data tables kept their fingerprints across the
rebuild.

## Failed checks

| # | Check (DQD numbering in the evidence) | Cause | Classification | Action |
| --- | --- | --- | --- | --- |
| 1 | `measurePersonCompleteness` on OBSERVATION_PERIOD: 68 of 116,352 persons (0.06%) have no period, threshold 0% | All 68 died (death dates 2008-01-01 to 2009-12-01), have 0 coverage months in every beneficiary file that lists them, and have no claim and no drug event: there is no observable time. CO-1 gives them no period; their PERSON and DEATH rows are kept, because the reconciliation counts every beneficiary. ETL-CMS adds the death date to its activity dates and would give them a one-day period at death | Source property + spec decision CO-1 | None now. Analyses need an observation period, so these persons drop out of cohorts by themselves. Candidate for a later spec: leave persons without observable time out of PERSON |
| 2 | `sourceConceptRecordCompleteness` on PROCEDURE_OCCURRENCE.procedure_source_concept_id: 9,844,950 of 10,592,238 rows (92.94%), threshold 10% | CPT-4 is not in the vocabulary (licensed; ADR-007). Of the 9,846,352 rows with procedure_concept_id 0, 9,844,147 (99.98%) carry a CPT-4-shaped code: 9,660,819 rows with 5 digits (6,639 codes, Category I) and 183,328 rows with 4 digits and F or T (363 codes, Category II and III). The rest: 1,133 HCPCS Level II rows (53 codes; 1,123 of them have an HCPCS source concept without a standard map, for example G8400 with 923 rows and dental D-codes), 448 ICD-9 procedure rows (15 codes; 279 with a source concept without a standard map) and 624 rows with codes that are not valid in any vocabulary (19 codes, for example `201E5`, `XXXXX`, `GO283` with the letter O) | Vocabulary licensing (CPT-4) + source property | User decision: load CPT-4 with a UMLS licence (Athena's CPT-4 step). The 2,205 rows without a CPT-4-shaped code would stay at 0; how many CPT-4-shaped codes CPT-4 covers can only be counted after loading it |
| 3 | `sourceValueCompleteness` on PROCEDURE_OCCURRENCE.procedure_source_value: 7,089 of 8,945 distinct source values (79.25%) have concept 0, threshold 10% | The same cause as #2: 7,002 of the 7,089 values are CPT-4-shaped | As #2 | As #2 |
| 4 | `standardConceptRecordCompleteness` on PROCEDURE_OCCURRENCE.procedure_concept_id: 9,846,352 of 10,592,238 rows (92.96%), threshold 5% | As #2; the build evidence predicted it (`docs/evidence/omop_cdm_synpuf.md`, "Concept coverage"). 1,402 more rows than #2: codes with a source concept but no standard map | As #2 | As #2 |
| 5 | `fkClass` on DRUG_STRENGTH.ingredient_concept_id: 3,587 of 2,966,568 rows (0.12%) | The same as in `cdm_mimic` (#6 there): vocabulary content, not ETL output. DRUG_ERA reads ingredients from CONCEPT_ANCESTOR, not DRUG_STRENGTH | Vocabulary content (third party) | None for the ETL |
| 6–159 | `plausibleGender` on 135 condition and 15 procedure concepts, `plausibleGenderUseDescendants` on 2 condition and 2 procedure concept groups (for example prostate, testis and female genital organ conditions and procedures): records in persons of the other sex above the 5% (concept) or 2% (descendants) threshold | The sex of a synthetic beneficiary is not tied to the codes of their synthetic claims. Over the 64 failed male-only checks, 197,226 of 357,193 records (55.22%) belong to women; women are 55.30% of persons (64,347 of 116,352). Over the 90 failed female-only checks, 132,234 of 314,202 records (42.09%) belong to men; men are 44.70% (52,005). Per check: male-only 44.4% to 100% (median 55.7%), female-only 25% to 60% (median 42.1%); 11 checks have fewer than 20 records. Records spread across the sexes about in proportion to the persons is what synthesis without the sex–diagnosis link produces. CMS's DE-SynPUF user manual says the synthesis altered the relationships between variables, that correlations cannot be relied on, and that the file has very limited inferential utility. The ETL maps sex as coded (`bene_sex_ident_cd` 1 → 8507, 2 → 8532, spec `person`); the golden test compares gender_concept_id with ETL-CMS's expected output (PASS) | Source property (synthetic data) | None for the ETL. DE-SynPUF results are not clinical evidence (project rule); the claims RWE report must say so |

## Notes

- 995 checks are "not applicable": DQD skips checks on tables and fields without records (for example VISIT_DETAIL,
  NOTE, SPECIMEN, EPISODE, PAYER_PLAN_PERIOD, COST, DOSE_ERA, which this ETL does not build) and 133
  `plausibleGender` concepts that do not occur.
- Achilles result rows went from 1,404,322 to 1,404,314 between the two runs (observation period analyses).
- The first run's detailed results stay local (`data/quality/cdm_synpuf/dqd_results_run1.json`, git-ignored).
- Source of the DE-SynPUF statements: CMS, *CMS Linkable 2008–2010 Medicare DE-SynPUF User Manual* (2013-01-15),
  sections 1 and 6 and appendices A and B,
  <https://www.cms.gov/Research-Statistics-Data-and-Systems/Downloadable-Public-Use-Files/SynPUFs/Downloads/SynPUF_DUG.pdf>.
- ETL-CMS behaviour cited above: `python_etl/CMS_SynPuf_ETL_CDM_v5.py` at `30dc509` (`determine_visits` adds the
  latest year's death date and each prescription's `SRVC_DT`; `write_observation_period_records` writes no period
  for a beneficiary without dates).
