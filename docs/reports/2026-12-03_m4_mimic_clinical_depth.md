# Milestone 4 report: MIMIC clinical depth (12 OMOP tables), custom mappings, vocabulary refresh, OHDSI data quality

| Item | Value |
| --- | --- |
| Period | 2026-12-03 (plan approved ~16:30 IST) to 2026-12-04 19:25 IST (Task 2b commit); Milestone 4, called Week 4 in older documents |
| Roles | Claude (AI assistant) wrote the code, specs and documents; the project owner approved the plan and then gave a blanket approval for the rest of the milestone (2026-12-03). The Milestone 4 specs were reviewed by Claude only. See `docs/project_roles.md` |
| Repository | `enterprise-healthcare-omop-rwe`, branch `main` |
| Commits | `2698884` … `9de7613`, plus the commit that adds this report (section 11) |
| Status | Tasks 1–8 and 2b complete. Everything ran on the local Docker stack (Spark container, PostgreSQL 16, `omop-hades`) on the project machine. Nothing is deployed on AWS. |
| Validation | PASS (`docs/evidence/week_4_validation.md`): evidence audit 45/45, static audit clean, 133 tests passed (1 skipped), lint 0 findings. The whole chain ran again after the vocabulary refresh (Task 2b); the reconciliation compares 3 rebuilds from the same code and inputs: identical. |

Every number in this report is copied from a committed evidence file under `docs/evidence/` or from
`docs/quality/dqd_cdm_mimic_review.md`. Healthcare data, the Parquet layers, run manifests, vocabulary files and OHDSI
tool output stay local and git-ignored.

## 1. Summary

- `cdm_mimic` grows from 5 to 12 OMOP CDM 5.4 tables: PROCEDURE_OCCURRENCE, MEASUREMENT, OBSERVATION,
  DRUG_EXPOSURE, DEATH, CONDITION_ERA and DRUG_ERA join CDM_SOURCE, PERSON, OBSERVATION_PERIOD (now 1.1.0, over every
  event table), VISIT_OCCURRENCE and CONDITION_OCCURRENCE. Twelve specs, all `tested`.
- Mappings were measured before the specs were written: mapping rate per source (ICD procedures, HCPCS, NDC, lab
  items), a Usagi review of the unmapped diagnosis codes, and the OHDSI/MIMIC custom mappings checked against our
  vocabulary release and written as OMOP SOURCE_TO_CONCEPT_MAP (3,901 rows, 2 excluded by review).
- Domain routing: the standard target's domain decides the CDM table (decision D6); targets in domains this ETL does
  not build (Device 9 rows, Episode 4) are counted and not written (D7).
- The PostgreSQL reload is atomic (shadow schema `cdm_mimic_load`, one transaction) — Week 3 open item 9 closed.
- Reconciliation 36/36: every row of every new table is recomputed in SQL from the staging schema, the vocabulary
  and the custom map, and compared both ways with 0 differences.
- New Athena bundle with Cancer Modifier and ICDO3 (Task 2b), loaded over the populated CDM with a tested
  drop/restore of the constraints. The 10 secondary-neoplasm codes left UNMATCHED in the Usagi review (decision D4)
  now map by the official 'Maps to' to Cancer Modifier concepts: condition concept_id 0 54 → 41 rows.
- OHDSI data quality: Achilles 1.7.2 (310 analyses, no result row below 5) and DataQualityDashboard 2.9.1 (2,384
  checks, 38 failed, 0 errors). Every failure is explained; the 7 Week 3 failures caused by empty tables are closed.
- Rabbit-in-a-Hat design regenerated from the 12 tested specs: 36 table arrows, 248 field arrows; Markdown document
  with 11 table sections and 37 diagrams, no data values.

## 2. Delivery by task

| Task | Delivered | Gate | Commits | Evidence |
| --- | --- | --- | --- | --- |
| 1. Atomic reload | Spark writes the shadow schema `cdm_mimic_load`; one server-side transaction replaces `cdm_mimic` | a failed load leaves `cdm_mimic` unchanged (test) | `2698884` | `omop_cdm_mimic.md`, `docs/runbooks/cdm_ddl_execution_order.md` |
| 2. Usagi review | 23 diagnosis codes without a standard 'Maps to' reviewed; all UNMATCHED with reasons (D4: 10 secondary-neoplasm codes need Cancer Modifier; D5: 13 ICD10CM Y92 place codes) | decision per code recorded | `32417be` | `usagi_review_mimic_iv_demo_diagnoses.md`, `config/mappings/mimic_iv_demo/usagi_diagnoses.csv` |
| 3. Mapping rate, new domains | ICD procedures, HCPCS, NDC and lab items measured on the data before the specs; analysis content (T2DM 30 persons, metformin 11) | DQD thresholds (information gates for HCPCS and NDC, D8) | `32417be` | `mapping_rate_mimic_iv_demo.md` |
| 4. Custom mappings | OHDSI/MIMIC `custom_mapping_csv` (pinned commit `d209ed37`, Apache-2.0) checked target by target against our release; written as SOURCE_TO_CONCEPT_MAP | invalid targets dropped or remapped; out-of-domain targets reviewed (D6) | `32417be` | `custom_mappings_mimic_iv_demo.md`, `config/mappings/mimic_iv_demo/source_to_concept_map.csv` |
| 5. Silver + vocabulary snapshot | labevents, d_labitems, pharmacy, prescriptions, procedures_icd, hcpcsevents, drgcodes typed by the mimic-code DDL; snapshot with procedure/HCPCS/NDC sources, UCUM units, the custom map and drug ingredients | Silver 10/10 PASS, quarantine 0; snapshot Parquet = PostgreSQL | `f8e3610` | `silver_mimic_iv_demo.md`, `vocab_snapshot.md` |
| 6. Specs | PROCEDURE_OCCURRENCE, MEASUREMENT, OBSERVATION, DRUG_EXPOSURE, DEATH, CONDITION_ERA, DRUG_ERA; OBSERVATION_PERIOD 1.1.0 (reviewed by Claude under the owner's blanket approval, decisions EV, M, OB, DR, DT, CE, DE) | specs gate PASS | `bec507c` | `mapping_specs_mimic_iv_demo.md` |
| 7. ETL + reconciliation | `omop_lakehouse.omop.events` (one event model for every source, routing by domain), transforms, eras; a second SQL implementation for every new table | reconciliation PASS; specs → `tested` | `bec507c`, `f1a772d` | `omop_cdm_mimic.md`, `reconciliation_mimic_iv_demo.md` |
| 8. Data quality + report | Achilles and DQD on 12 tables; every new failure reviewed; Rabbit-in-a-Hat regenerated; this report | DQD errors 0; failures explained | `f1a772d`, report commit | `dqd_cdm_mimic.md`, `docs/quality/dqd_cdm_mimic_review.md`, `mappings/rabbit_in_a_hat/mimic_iv_demo_md/` |
| 2b. Vocabulary refresh | Athena bundle `OMOP_RWE_CDM54_2026-12_oncology` (same release v20260829, 26 vocabularies: the 24 before + ICDO3 + Cancer Modifier); `apply_cdm_ddl.py --drop` for keys, indices and foreign keys; reload, validation, downstream reruns | bundle 12/12 files by CRC-32; vocabulary gates PASS; FK 22 + 156 strict; reconciliation 36/36 | `9de7613` | `vocab_bundle_verification.md`, `vocabulary_load.md`, `vocabulary_validation.md`, `cdm_ddl_execution_log.md` |

## 3. Key results

| Area | Result |
| --- | --- |
| Silver | 10/10 tables PASS, quarantine 0: patients 100, admissions 275, diagnoses_icd 4,506, d_labitems 1,622, labevents 107,727, pharmacy 15,306, prescriptions 18,087, procedures_icd 722, hcpcsevents 61, drgcodes 454; 753 warnings RX-W1 (prescription stop before start; rule DR-2 uses the start) |
| Vocabulary (Task 2b) | release `v5.0 29-AUG-26`, 63 vocabularies, 137,439,562 rows (was 133,344,754); concept 6,745,525; 'Maps to' 4,844,992 with 0 non-standard or invalid targets; PK 5/5, indices 21/21, FK 22/22 validated |
| Vocabulary snapshot | concept_source 1,660,178; maps_to 1,386,611; units 1,130; custom map 3,901; custom-map targets 2,945; drug → ingredient 58,469 |
| OMOP rows (Parquet = PostgreSQL) | cdm_source 1, person 100, observation_period 100, visit_occurrence 275, condition_occurrence 3,945, procedure_occurrence 789, measurement 107,779, observation 2,040, drug_exposure 18,163, death 31, condition_era 3,469, drug_era 7,683 |
| Routing (rows after mapping, by target domain) | diagnoses_icd 4,506 → Condition 3,945 (+ Observation 744, Measurement 51, Procedure 36, Episode 4 not written; 274 one-to-many extras); procedures_icd 722 → Procedure 721, Drug 1, Measurement 1; hcpcsevents 61 → Procedure 32, Observation 29; labevents 107,727 → Measurement; prescriptions 18,087 → Drug 18,162, Device 9 not written; admissions → Observation 813; drgcodes → Observation 454 |
| Concept coverage (concept_id 0) | condition 41 (1.04%), procedure 31 (3.93%: 30 CPT4 rows, D3), measurement 5,155 (4.78%: lab items without a custom-map target), observation 0, drug 616 (3.39%; 16.71% before the label fallback DR-1); all under the DQD threshold 5% |
| Units and routes | unit_concept_id 0: 2,161 of 93,346 rows with a unit (2.32%); route_concept_id 0: 57 of 18,156 (0.31%); 223 drug rows with a concept but no RxNorm ingredient (left out of DRUG_ERA) |
| Reconciliation | 36/36: 20 expected values (2 of them INFO: the eras have no independent count), 14 SQL comparisons with 0 differences (person IDs and values, visit IDs and values, condition, procedure, measurement, observation, drug, death, both eras, observation periods, vocabulary version), copies identical, 3 rebuilds identical |
| Achilles | 1.7.2: 310 analyses, 9,675 result rows, 2,436 distribution rows; small-cell count 5, rows below it 0; unexpected error reports 0; 21 s |
| DataQualityDashboard | 2.9.1: 2,384 checks: 1,154 passed, 38 failed, 1,192 not applicable, 0 errors (DQD overview 98.41%); 125 s |
| DQD failures | 3 source-concept completeness (local lab items, admission facts and DRG, prescriptions without an NDC — spec decisions); 2 visit admitted_from / discharged_to (Week 3); 1 DRUG_STRENGTH `fkClass` (vocabulary content); 2 unit plausibility (MCHC recorded as `%` for one lab item; a unit synonym for urine epithelial cells); 1 quantity 0 in 288 prescriptions; 29 date plausibility (MIMIC date shift) |
| Rabbit-in-a-Hat | 36 table arrows (31 added), 248 field arrows from the 12 specs; Markdown: 11 table sections, 37 diagrams, value counts discarded before generation |

## 4. Implementation status

| Capability | Implemented | Tested | Run locally | Deployed on AWS |
| --- | --- | --- | --- | --- |
| ETL framework, Bronze, Silver (10 MIMIC tables) | Yes | Yes | Yes | No |
| Vocabulary load, validation and refresh over a loaded CDM | Yes | Yes (sandbox drop/restore test; Task 2b run) | Yes | No |
| Mapping-rate analysis, Usagi review, custom mappings (SOURCE_TO_CONCEPT_MAP) | Yes | Yes | Yes | No |
| OMOP: 12 tables incl. procedures, measurements, observations, drugs, death, eras | Yes | Yes (reconciliation 36/36) | Yes | No |
| Atomic PostgreSQL reload (shadow schema) | Yes | Yes | Yes | No |
| Achilles and DataQualityDashboard on 12 tables | Yes | Yes (failures reviewed) | Yes | No |
| Rabbit-in-a-Hat design generated from the specs | Yes | Yes | Yes | No |
| Row-level incremental loads (CDC merge, late-arriving records) | No: file-level change capture in Bronze; full, idempotent rebuilds after it | — | — | No |
| DEVICE_EXPOSURE, EPISODE, 'Maps to value' | No (D7, OB-5) | — | — | No |
| Claims ETL (CMS DE-SynPUF) | No | — | — | No |
| ATLAS / WebAPI, Type 2 diabetes cohort, RWE analytics | No | — | — | No |
| AWS (S3, Glue, Redshift, Terraform) | No | — | — | No |

## 5. Data protection controls applied

- Week 3 controls stay in place (git-ignored data, counts-only evidence, small-cell count 5 in Achilles, `<5` in the
  DQD evidence, credentials only in `.env`, images pinned by digest).
- Vocabulary files are licensed content: the Athena download link is personal and never stored; the zip, the
  extracted files and the snapshot stay local; evidence holds counts, IDs and hashes only.
- The custom mappings are copies of an Apache-2.0 repository at a pinned commit, each file checked by SHA-256.
- DQD drill-downs for this review were counted on the local Parquet copy; only counts and medians are reported.
- The Rabbit-in-a-Hat document is generated after the scan report's value counts are discarded
  (`scripts/RiahMarkdown.java`), then sanitized as before.

These are engineering controls for a portfolio project on open data; they are not a HIPAA compliance claim.

## 6. Decisions

| Decision | Where |
| --- | --- |
| D1: custom mappings as OMOP SOURCE_TO_CONCEPT_MAP; the shared `vocab` schema stays the Athena release (no 2-billion concepts) | `config/mappings/mimic_iv_demo/source_to_concept_map.csv` |
| D2: hosp module only; ICU tables later | Week 4 plan |
| D3: CPT4 is not licensed here; HCPCS CPT4 codes get concept_id 0 with the source value kept | `procedure_occurrence.yaml` |
| D4 / D5: 10 secondary-neoplasm codes and 13 Y92 place codes UNMATCHED in the Usagi review; D4 closed by the Task 2b bundle (official 'Maps to' Cancer Modifier) | `usagi_diagnoses.csv`, this report |
| D6: the standard target's domain decides the table; reviewed exclusions (unit 'None'; a fat-emulsion syringe that maps to a Device HCPCS code) | `coverage.yaml`, `custom_mappings.py` |
| D7: Device and Episode targets are counted, not written | `coverage.yaml` |
| D8: mapping-rate gates for HCPCS and prescriptions are information; the build and DQD measure the tables | `coverage.yaml` |
| Spec decisions EV-1 (deterministic IDs), M-1..M-6, OB-1..OB-5, DR-1..DR-5, DT-1..DT-3, CE/DE 30-day eras, O-4 (observation period over every event table) | specs in `config/mappings/mimic_iv_demo/` |
| Vocabulary refresh over a loaded CDM: drop FKs (CDM + vocab), vocab indices and PKs; load; validate; restore; FK on the CDM strict | `scripts/apply_cdm_ddl.py --drop`, DDL runbook |
| A same-release bundle with more vocabularies goes to its own folder (`athena_v20260829_onc`); the old one stays for a rollback; the registry keeps both | `config/sources/source_registry.yaml` |

## 7. Findings

- The ETL, the SQL reimplementation and the mapping-rate projection agree on every count, before and after the
  vocabulary refresh.
- Cancer Modifier concepts are in the Measurement domain, so the 13 secondary-neoplasm diagnosis rows become 19
  MEASUREMENT rows (some codes map to two sites), not conditions.
- One lab item (MCHC) is recorded with two unit labels (`g/dL` 1,555 rows, `%` 1,205 rows) on the same scale; a
  reviewed per-item unit correction is a candidate (M-7).
- 288 prescriptions record a dispensed quantity of 0; kept by DR-3, flagged by DQD (1.67%, threshold 1%).
- Athena served the zip with chunked transfer encoding; two `curl.exe` downloads ended about 4.8 MB early (no zip
  central directory), while the browser downloads were complete (1,034,398,568 bytes, the same SHA-256 twice).
  `tar` extracted the truncated zip without an error; Python's zipfile check found the problem.
- The Rabbit-in-a-Hat diagrams were generated in Claude's cloud workspace and copied to the project machine; the
  copy step added a C2PA content-credentials chunk (`caBX`, about 5.8 KB) to each PNG. The image data (`IDAT`) is the
  generator's output, unchanged.

## 8. Problems found and fixed

| Problem | Cause | Fix |
| --- | --- | --- |
| Tasks 2–4 batch: pytest `KeyError: 'spec'` | Only changed modules were tested before the batch | Full suite before every batch; the guarded commit stopped it |
| custom_mappings: 3 out-of-domain targets | OHDSI targets in Observation/Device domains | Decision D6 (route by domain) and two reviewed exclusions |
| Reconciliation test hung | Spark's 1 GB driver heap with two builds in one session (GC) | Driver memory 3 GB by default; the build releases its cached tables; tests restructured |
| Batch run with Docker Desktop stopped | Engine not running after a restart | Batches start Docker Desktop and wait for a healthy `omop-postgres` |
| Vocabulary bundle "not a zip file" | Truncated `curl.exe` downloads (chunked response) | Use the complete browser download; Python `zipfile` check before any database change |
| `custom_mappings.py` crashed after writing its outputs | `→` printed to stdout redirected to a file (Windows cp1252) | `PYTHONUTF8=1` in the batches |
| Rabbit-in-a-Hat GUI not reachable for automation | The Java window is not an app the automation can drive | `scripts/RiahMarkdown.java` calls the same generator class (identical output on two runs) |

## 9. Open items for Week 5 (plan not yet approved)

1. Phase B: ATLAS / WebAPI on `cdm_mimic`, Type 2 diabetes cohort and descriptive RWE analytics.
2. Candidate spec 1.1.0 changes from the DQD review: MCHC unit correction (M-7), quantity 0 → NULL, DRG source
   concepts, `admitted_from` / `discharged_to` Visit concepts — each needs review and changes reconciled numbers.
3. DEVICE_EXPOSURE (9 NDC rows) and 'Maps to value' for routed billing codes (OB-5).
4. CMS DE-SynPUF claims ETL (Phase C).
5. LICENSE file and OHDSI attribution before the repository is made public.
6. ADR comparing AWS Glue 5.1 and 6.0 before AWS work (Phase D).
7. Week 3 items still open: a results schema per CDM, CRLF note for `cdm_ddl_execution_log.md`.

## 10. Overall status estimate

Method as in Week 3: the 16 final deliverables of the project brief, done = 1, partial = 0.5, not started = 0. An
estimate, not a measurement.

| State | Deliverables |
| --- | --- |
| Partial (11) | enterprise architecture (local layers only), healthcare data ingestion, source-to-target mapping, OMOP CDM implementation, terminology mapping, Python/PySpark ETL, data quality reports, OHDSI tooling, automated tests, GitHub-ready repository, technical documentation |
| Not started (5) | AWS implementation, ATLAS cohort, RWE analytics, security documentation, interview preparation |

About 35% complete, unchanged by this method (Week 3 end: about 35%): no deliverable changed state. The partial ones
are deeper — OMOP, terminology mapping, data quality and OHDSI tooling now cover all MIMIC hosp domains — but each
still waits for claims data, ATLAS or AWS before it can count as done.

## 11. Week 4 commits

| Commit | Content |
| --- | --- |
| `2698884` | Task 1: atomic PostgreSQL reload through the `cdm_mimic_load` shadow schema |
| `32417be` | Tasks 2–4: Usagi review, mapping rate for new domains, OHDSI custom mappings as SOURCE_TO_CONCEPT_MAP |
| `f8e3610` | Task 5: Silver for labs, drugs, procedures and DRG; vocabulary snapshot with units, custom map and drug ingredients |
| `bec507c` | Tasks 6–7: specs and ETL for procedures, measurements, observations, drugs, deaths and eras; observation period 1.1.0; SQL reconciliation |
| `f1a772d` | Task 8a: Week 4 specs tested; Achilles and DataQualityDashboard on the 12-table CDM |
| `9de7613` | Task 2b: Athena bundle with Cancer Modifier; vocabulary refreshed over the loaded CDM; rebuild and data quality; Rabbit-in-a-Hat regenerated |
| next | Task 8b: DQD review, this report, README |
