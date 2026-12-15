# Milestone 8 report: security and privacy, FHIR R4 track, engineering hardening and AWS teardown

| Item | Value |
| --- | --- |
| Period | 2026-12-13 08:05 to 2026-12-15, Phase E (Milestone 8; called Week 8 in older documents) |
| Roles | See `docs/project_roles.md` |
| Repository | `enterprise-healthcare-omop-rwe`, branch `main` |
| Commits | `93a0b65` (Task 1); `9c23143` (Task 2); `97dc612`, `1b63c19`, `1ee05e9`, `4c17532`, `b423f56`, `4e66766` (Task 3); `682a0ea`, `4e33673`, `5b77c36` to `27896b3` (Task 4); `75afdc3`, `9ce1262` (Task 5); `457fb4e` (Task 6); `e8f3463`, `7a5ee8a`, `350fcfe`, `6e856a9` (Task 7); `104e71e`, `af19606`, `46fb24c`, `1019309`, `639f096`, `96aac9f` (Task 8); `cd96e77`, `4d3838b` (Task 9), plus the commit that adds this report |
| Status | Tasks 1–9 complete. The AWS stack of Milestone 7 was removed on 2026-12-15 with `terraform destroy` (69 resources). The local platform stays the reference; the AWS evidence stays as the record of the deployment |
| Spend | USD 2.96 for the month to 2026-12-15 (USD 2.51 usage + USD 0.45 tax; Cost Explorer can be a day behind); Redshift 3,120 RPU-seconds in all (USD 0.37 at list price), paid by the Serverless free trial |

Numbers come from the committed evidence under `docs/evidence/` and from the verification notes of the commits named.

## 1. Summary

- Security and privacy: the HIPAA Security Rule technical safeguards (45 CFR 164.312) mapped to the local and AWS
  controls and to the evidence that checked each one (`docs/security/security_and_privacy.md`). Not a compliance
  claim: the data are open or synthetic.
- FHIR R4 track: the same 100 MIMIC-IV Demo patients from the FHIR R4 release (MIMIC-IV Demo on FHIR 2.1.0) through
  Bronze, a Silver FHIR adapter and `cdm_mimic_fhir`, reconciled row by row against the CSV-built `cdm_mimic`:
  0 unexplained rows in 11 tables (ADR-009).
- Engineering: CI in four jobs (lint, types and audit; tests with PostgreSQL; Terraform; Docker), a Dagster DAG
  with retries, alerts and restart from the failed step (ADR-010), Silver snapshots and incremental Silver tables in
  Delta Lake (ADR-011), and PySpark 3.5.8 for a security advisory. 323 tests pass in CI; package coverage 93.16%.
- Transparency: who decided, wrote and reviewed what is recorded in `docs/project_roles.md`; Apache-2.0 licence.
- AWS removed after the last cost evidence, as decided on 2026-12-13 (ADR-008, consequences).

## 2. Delivery by task

| Task | Delivered | Gate | Commits | Evidence |
| --- | --- | --- | --- | --- |
| 1. Security, privacy and teardown plan | `docs/security/security_and_privacy.md` (data classification, 164.312 safeguards, secrets, detection, known gaps); `docs/runbooks/aws_teardown.md`; the Milestone 7 report | Every control points to the evidence that checked it | `93a0b65` | `docs/security/security_and_privacy.md` |
| 2. GitHub-ready | CI (ruff and unit tests), README for visitors, Apache-2.0 licence | Unit tests on a clean clone: 201 passed, 2 PostgreSQL tests skipped | `9c23143` | `.github/workflows/ci.yml`, `LICENSE` |
| 3. FHIR R4 track | Source enabled with checksums and NDJSON validation; Bronze keeps each FHIR resource as raw JSON with its line number; Silver FHIR adapter to MIMIC-shaped tables; `cdm_mimic_fhir` from 12 delta specs (FH-* decisions); cross-format reconciliation; ADR-009 and a runbook | Silver 6/6 PASS, quarantine 0, rows equal to the CSV source; OMOP every gate PASS, primary keys 23/23, indices 49/49, foreign keys 156/156; reconciliation PASS, 0 unexplained rows | `97dc612`, `1b63c19`, `1ee05e9`, `4c17532`, `b423f56`, `4e66766` | `silver_mimic_iv_fhir_demo.md`, `omop_cdm_mimic_fhir.md`, `reconcile_cdm_mimic_vs_cdm_mimic_fhir.md` |
| 4. Roles and review follow-up | `docs/project_roles.md` from the Git history; dated milestone reports; `docs/design_faq.md`; reviewer and approval fields in 36 mapping specs with a guard test; ADR and report role lines point to `docs/project_roles.md` | Documentation reference check: 0 new broken paths; spec tests pass | `682a0ea`, `4e33673`, `5b77c36` to `27896b3` | `docs/project_roles.md` |
| 5. CI hardening | Four CI jobs; `pip install -e .` with a build system; PostgreSQL tests that are an error in CI when skipped; coverage floors from the measured baseline; mypy baseline; pip-audit; Terraform and Docker checks | CI: 257 passed, 0 skipped; coverage 88.63% (package), 22.34% (scripts) | `75afdc3`, `9ce1262` | `docs/runbooks/ci_local_checks.md` |
| 6. Orchestration | Dagster job from a declarative catalog (17 nodes, sources as partitions): retries with backoff for transient failures only, failure alerts, restart from the failed step; the existing entry points unchanged | Failure-recovery run on the project machine with Docker Desktop stopped: five Dagster runs, the last SUCCESS; every MIMIC count and data fingerprint unchanged except `cdm_source` | `457fb4e` | `orchestration_failure_recovery.md`, ADR-010 |
| 7. Silver snapshots and incremental Silver | A Silver run publishes all its tables or none and commits a snapshot; the CDM builds read one snapshot; opt-in incremental tables merged by key into Delta Lake 3.3.2 (IS-1 to IS-10) | Real `mimic_iv_demo` run: Silver 10/10, snapshot committed, CDM build read it as consistent, fingerprints unchanged except `cdm_source`; 318 passed on the project machine | `e8f3463`, `7a5ee8a`, `350fcfe`, `6e856a9` | ADR-011 |
| 8. Security patch and tests | PySpark 3.5.8 in the Spark image (GHSA-9437-39hj-3c93), pip-audit with no ignored advisory; end-to-end tests of the golden test and the claims build `main()`; package floor 93%; CI retries the image build | CI: 323 passed, 0 skipped; package coverage 93.16%; project machine: smoke test 5/5 on Spark 3.5.8, image pins gate PASS | `104e71e`, `af19606`, `46fb24c`, `1019309`, `639f096`, `96aac9f` | `spark_smoke_test.md`, `image_pins.md`, ADR-003 update |
| 9. AWS teardown | Last cost and Redshift evidence; state moved from S3 to a local file; `force_destroy` on the six buckets; destroy; Redshift log groups; checks; runbook guard against running step 3 on an empty state | Final state 0 resources (69 before the last destroy); no bucket, Redshift workgroup, KMS alias or Redshift log group left; 6 KMS keys pending deletion | `cd96e77`, `4d3838b` | `docs/evidence/aws/cost.md`, `redshift_usage.md`, ADR-008 |

## 3. Key results

| Area | Result |
| --- | --- |
| FHIR Silver | 6/6 PASS, quarantine 0; rows equal to the CSV source (100, 275, 4,506, 722, 107,727, 18,087). Prescriptions: 17,552 resources − 2,327 POE orders + 2,862 rows from MedicationMix expansion = 18,087 |
| `cdm_mimic_fhir` | Every gate PASS; PostgreSQL rows = Parquet rows; equal row counts with `cdm_mimic` in 8 tables (person 100, visit_occurrence 275, condition_occurrence 3,945, measurement 107,779, drug_exposure 18,163, …) |
| CSV vs FHIR CDM | PASS, 0 unexplained rows in 11 tables; measurement 90,750 identical + 17,029 explained pairs; drug_exposure 14,566 + 3,597; observation 727 + 17 + 1,296 rows only in the CSV build (admission facts and DRG rows are not in FHIR Silver) |
| CI | Four jobs on every push and pull request; 323 passed, 0 skipped, including the 2 PostgreSQL and 10 Delta Lake tests; package coverage 93.16% (4,003 of 4,297 statements, floor 93%), scripts 22.38% (floor 22%) |
| Orchestration | Pipeline run `d84d6b84`: `bronze` failed as transient with Docker stopped and was retried with backoff; after Docker started, a re-execution from `bronze` passed 14 nodes; two permanent failures in `webapi_source` raised one alert each and were fixed; the last re-execution passed |
| Silver snapshot | `20261214T113112Z-885c7c4c` (10 tables, `mimic_iv_demo`) |
| Spark image | Python 3.11, Spark 3.5.8, Java 17.0.21.1; smoke test 5/5; image pins gate PASS (project machine, 2026-12-15) |
| AWS spend | USD 2.96 for the month to 2026-12-15: Glue 1.65, KMS 0.60, S3 0.16, Secrets Manager 0.08, Cost Explorer 0.02, tax 0.45 |
| Redshift usage | 3,120 RPU-seconds (0.87 RPU-hours, USD 0.37 at list price), all on 2026-12-08; paid by the Serverless free trial |
| Teardown | 2026-12-15: first destroy at 14:45–14:47 IST. Step 3 of the runbook was then run twice more on the empty state, which created the stack again (KMS keys created at 15:24 and 18:25 IST); each time it was destroyed again (by 15:30 and 18:30). Last destroy: 69 resources (69 in the state before, 0 after). Final checks (18:55 IST): no bucket, Redshift workgroup, KMS alias or Redshift log group; 6 project KMS keys (two per stack), all `PendingDeletion` until 2026-12-22, not charged |

## 4. Decisions

| Id | Decision | Where |
| --- | --- | --- |
| D-1 | FHIR R4 as a second format of the same patients, through the same Silver checks and OMOP engine; differences as FH-* decisions in delta specs; the cross-format reconciliation as the test. Drug start: `validityPeriod.start`, else `authoredOn` (FH-D1, the owner's choice) | ADR-009 |
| D-2 | Dagster for orchestration; AWS Step Functions evaluated, not deployed | ADR-010 |
| D-3 | Silver snapshots, and incremental Silver tables in Delta Lake 3.3.2 (the version AWS Glue 5.1 ships), local only | ADR-011 |
| D-4 | PySpark 3.5.8 in the image: one patch release ahead of Glue 5.1 (3.5.6) for a security fix | ADR-003 update of 2026-12-15 |
| D-5 | Coverage floors are the measured value rounded down | `docs/runbooks/ci_local_checks.md` |
| D-6 | Apache-2.0 licence | `LICENSE` |
| D-7 | Keep the AWS stack until the end of Week 8, then destroy it (owner, 2026-12-13) | ADR-008, consequences |

## 5. Problems and fixes

| Problem | Cause | Fix |
| --- | --- | --- |
| First `cdm_mimic_fhir` run: 853 rows failed the NOT NULL/varchar gate; nothing published | The FHIR converter copies a lab comment into `valueString`; some exceed `value_source_value` varchar(50) | A `valueString` equal to the note text becomes NULL, counted by LAB-W4 (9,596 rows) (`4c17532`) |
| First run of the new CI failed in `terraform validate` | The lock file held only the Windows checksum of the AWS provider | `terraform providers lock` for Windows and Linux (`9ce1262`) |
| `docs/project_roles.md` counts went stale at once | Counts without an anchor commit; the check command undercounted | Counts anchored to `4e66766`; check commands use `--grep` (`4e33673`) |
| `setup_webapi.py results` and `source` could not run twice | WebAPI's DDL without `IF NOT EXISTS`; a foreign key once a cohort was generated | `IF NOT EXISTS` added; source registration made one-time setup (ADR-010, findings 4 and 5) |
| pip-audit ignored a Spark advisory (PYSEC-2026-3966) | PySpark 3.5.6 kept for Glue parity | PySpark 3.5.8 in the image; the ignore removed (`104e71e`) |
| Two commits of the project machine were not on GitHub when `main` moved on | Commits on the project machine while pull requests were merged on GitHub | Merged with `main`, conflicts in 3 files resolved by keeping both sides (PR #4) |
| Teardown runbook: `backend_override.tf` rejected | Terraform does not accept a nested block on one line | The runbook writes the file on three lines (`4d3838b`) |
| Teardown: the stack was created again twice after the first destroy | Step 3 run again on the empty state: its first plan then adds the whole stack, and it was applied | Destroyed again each time; the runbook now stops step 3 when the state is empty. The resources of the extra cycles existed for minutes; the Cost Explorer check after 2026-12-16 will show their cost |
| CI Docker job: `digest mismatch` for both Delta jars | Maven Central answered with content that was not the jar | Up to 3 build attempts; the SHA-256 pins stay (`96aac9f`) |

## 6. Limits

- Not a HIPAA compliance claim: no BAA, risk analysis or review; the data are open or synthetic.
- `cdm_mimic_fhir` has no Achilles or DataQualityDashboard run and no AWS run (ADR-009).
- Incremental Silver ran on small synthetic change sets in the tests only; Delta Lake on S3 and AWS Glue is not built
  (ADR-011).
- Orchestration runs on the project machine only (ADR-010).
- AWS is removed: the AWS evidence records what ran; to run it again, apply the Terraform stack and follow the AWS
  runbooks. Cost Explorer can be a day behind, so the charges of 2026-12-15 are not all in the figures above.
- mypy has a documented baseline of suppressed modules (`pyproject.toml`).

## 7. Next

- Release v1.0.0 of the repository.
- A last Cost Explorer check after 2026-12-16 for the charges of the teardown day.
