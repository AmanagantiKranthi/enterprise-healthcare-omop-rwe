# Interview preparation: Senior OMOP Data Engineer / Healthcare Data Architect

How to talk about this project in a technical interview, with answers that point to the code and evidence in this
repository. Written 2026-12-13 (Week 8). Every number here is in a committed evidence file; check before quoting.

## 0. Presenting the project honestly

- It is a **portfolio project**, built by one person on open (MIMIC-IV Demo, ODbL), synthetic (CMS DE-SynPUF,
  Synthea) and reference (Eunomia) data. It is not production work and handled no PHI.
- It was built with an AI assistant acting as mentor and pair programmer; every command was run, every result read
  and every decision recorded by the owner. If asked, say so plainly, and show that you can explain each decision
  and change the code.
- Separate what was **implemented, tested, run locally and deployed on AWS** (the README evidence table does this
  column by column). The AWS stack runs in a personal account and is removed after Week 8 (`docs/runbooks/aws_teardown.md`); the evidence stays.
- No HIPAA compliance claim: HIPAA-aligned technical safeguards on non-PHI data (`docs/security/security_and_privacy.md`).

## 1. Pitches

**30 seconds.** "I built an OMOP CDM 5.4 lakehouse from raw EHR and claims data: MIMIC-IV Demo and CMS DE-SynPUF go
Bronze → Silver → OMOP with PySpark, driven by versioned source-to-target specs. Each CDM is reconciled row by row
against an independent SQL restatement, checked with Achilles and DataQualityDashboard, and served to ATLAS. A Type 2
diabetes cohort is defined as code and feeds a descriptive RWE mart. The same code runs on AWS Glue, the Gold layer
on Redshift Serverless, all in Terraform with KMS, CloudTrail and alerts — and every AWS output equals the local one."

**2 minutes.** Add: the vocabulary (Athena release, mapping-rate analysis, Usagi for the gaps, custom
SOURCE_TO_CONCEPT_MAP); the quality gates (golden test against ETL-CMS, 0 rows differ in reconciliation, strict
foreign keys, DQD failures each explained); one hard problem (section 4); what you would change for production
(section 6).

## 2. Architecture walkthrough (whiteboard order)

1. **Sources** → `config/sources/source_registry.yaml`: licence, version, SHA-256 of every file.
2. **Bronze** (`ingestion/bronze.py`): files as received → Parquet with ingestion columns; a SHA-256 ledger makes
   reruns idempotent and detects changed files.
3. **Silver** (`silver/build.py`): typed by a schema contract; required columns, key duplicates, foreign keys and
   rules; failing rows go to quarantine with a reason. A vocabulary snapshot (source concepts, `Maps to`, units,
   custom map, drug ingredients) is taken from PostgreSQL into Parquet.
4. **OMOP CDM** (`omop/build.py`, `omop/claims_build.py`): YAML specs (`config/mappings/`) drive the transforms;
   output conforms to the official DDL (column order, types, lengths); gates before publishing; atomic publish.
5. **Quality**: reconciliation (`quality/reconcile*.py`), golden test, Achilles, DQD, keys.
6. **Gold**: cohort as code in WebAPI → person-level mart (`sql/gold/rwe_t2dm.sql`) → suppressed report.
7. **AWS** (ADR-008): S3 per layer, Glue 5.1 Flex, Glue Data Catalog, Redshift Serverless, KMS, CloudTrail, SNS,
   Terraform.

## 3. Question bank

### OMOP CDM and vocabularies

| Question | Answer from this project |
| --- | --- |
| Why CDM 5.4 and not 5.5? | Tool support: Achilles, DQD 2.9.1 and WebAPI 2.x support 5.4; 5.5 was not confirmed for them when inspected. The version is a configuration value (ADR-001). |
| Standard vs source concept? | The source code keeps its source concept in `*_source_concept_id`; the `Maps to` relationship gives the standard concept in `*_concept_id`; no valid standard mapping → `concept_id` 0 with the source value kept. |
| How do you decide the target table? | By the domain of the standard concept, not the source table (decision D6): an ICD code that maps to a Measurement concept goes to MEASUREMENT. Device and Episode targets are counted, not written, in the MIMIC ETL (D7). |
| How do you find "Type 2 diabetes and its descendants"? | `concept_ancestor` from 201826, keeping valid descendants; the same pattern for ATC drug classes (A10 and subclasses). |
| How is OBSERVATION_PERIOD built? | MIMIC: from the earliest to the latest event of the person (spec `observation_period`). Claims: from enrolled months, extended by dispensing dates, not by inferred supply ends (CO-1 1.1.0, found by DQD). |
| What is a key map and why persistent? | Surrogate keys for visits and care sites are kept in a map keyed by the source identity, so a rebuild or a new platform gives the same IDs (ADR-007 CK-1). Moving to Glue without the maps gave 7/16 equal fingerprints; with them 15/16. |
| How did you handle unmapped codes? | Mapping-rate analysis per vocabulary (`scripts/mapping_rate.py`); Usagi review of unmapped diagnoses (23 decisions); the OHDSI/MIMIC custom mappings as SOURCE_TO_CONCEPT_MAP (3,901 rows, every target valid and standard). |
| CPT-4? | Not loaded without a UMLS licence: CPT-4 codes keep concept 0 and their source value. On claims this makes HbA1c testing unmeasurable — stated as a limit, not hidden. |

### ETL and source-to-target mapping

| Question | Answer |
| --- | --- |
| What is in a mapping spec? | Column-level lineage: target column, source columns, rule, decision ids, version and review state (`draft` → `reviewed` → `tested`). A gate checks every spec against the DDL, the staging data and the vocabulary; 0 uncovered source values. |
| How is the ETL idempotent? | Every run has a run id and a manifest; outputs are written to a staging location and published atomically (local folder rename, S3 pointer `_current.json`, PostgreSQL reload through a shadow schema in one transaction). A rerun with the same input gives the same fingerprints. |
| Incremental ingestion / CDC? | Bronze is file-level change capture: the SHA-256 ledger skips files already ingested and picks up changed ones. Row-level CDC is not implemented; the sources are batch extracts. |
| Bad rows? | Silver rules route them to quarantine with a reason; warnings keep the row and flag it. 0 quarantined in both sources; warnings counted in the evidence. |
| Schema change at the source? | The Silver schema contract stops the run; the change becomes a reviewed spec version, never a silent pass-through. |
| How do you prove the ETL is right? | Independent restatement: the whole ETL rewritten in SQL on the raw staging schema and compared row by row both ways (MIMIC 36/36 checks, SynPUF 20/20, 0 rows differ). Plus the golden test against ETL-CMS's expected output, strict foreign keys and DQD. |

### Data quality and OHDSI tools

| Question | Answer |
| --- | --- |
| DQD results? | MIMIC: 2,384 checks, 38 failed, 0 errors; SynPUF: 159 failed (154 sex-plausibility from the synthesis, CPT-4 completeness, 68 persons without observable time). Each failure has a written explanation (`docs/quality/`). |
| A DQD failure that found a real defect? | Observation periods extended past death by inferred drug supply ends (624 periods) → CO-1 1.1.0, now 0. |
| WhiteRabbit privacy? | `MIN_CELL_COUNT` 5, enforced by the script; scan reports stay local. |
| Rabbit-in-a-Hat? | The ETL design document is generated from the YAML specs (36 table / 248 field arrows), so it never drifts from the code. |
| Cohort as code? | The CIRCE JSON is in Git; a script creates or updates it in WebAPI, generates it on each source and compares it with a second, hand-written SQL implementation (0 differences on both). |

### Spark and engineering

| Question | Answer |
| --- | --- |
| Spark tuning you did? | SynPUF Silver killed the JVM (5 GB heap in a 6 GB container) → 4 GB heap, 64 shuffle partitions, `local[4]`. Glue: 10 G.1X workers and 144 partitions for SynPUF. Large cached plans ran out of memory → intermediates written to Parquet. |
| A SQL performance problem? | The RWE mart as one statement with CTEs ran over 80 minutes on 67,667 persons (no statistics, every drug exposure expanded over `concept_ancestor`); staged temporary tables with keys and statistics: 24 seconds, same rows. |
| Testing? | Unit tests in the Spark container (framework, lookups, transforms, suppression rules, AWS helpers with fakes), integration tests on a throwaway PostgreSQL, ruff with security rules. |
| Session settings that matter? | UTC time zone and ANSI mode in every Spark session, so dates and casts behave the same locally and on Glue. |

### AWS

| Question | Answer |
| --- | --- |
| Why Glue 5.1 and not 6.0? | 5.1 is the runtime of the local image (Spark 3.5.6, Python 3.11), so the tested code is the deployed code; Glue 6 means Spark 4 and needs its own tests first. Flex is cheaper for batch (USD 0.29 vs 0.44 per DPU-hour in Mumbai). |
| S3 has no rename — how do you publish atomically? | Each run writes `<table>/run=<id>/`; publishing writes one small `_current.json` pointer (a single PUT); readers follow it; the previous run stays for rollback (AW-12). |
| How did you load Redshift? | Official OHDSI Redshift DDL; `COPY ... FORMAT AS PARQUET` through a manifest of the published run's files; vocabulary from the Athena files as gzip parts through a manifest (82 million rows in 14 s); FLOAT columns through a NUMERIC(38,10) staging table because the Parquet keeps decimals. |
| How do you know Redshift is right? | Row counts per table = local PostgreSQL; the cohort and the mart compared column by column with aggregates that also catch values moved between rows (sum of person_id × value): 9/9 and 81/81. |
| Security on AWS? | Two customer managed keys, SSE-KMS only, TLS only, public access blocked, versioning; multi-region CloudTrail with validation; least-privilege service roles; Redshift private, Data API with a Redshift-managed secret; alerts; Access Analyzer 0 findings. |
| Cost control? | Estimate before every apply; budget USD 20 with alerts; Redshift 4/4 RPU and a daily usage limit; Glue Flex, small worker counts, one concurrent run. Actual: USD 2.67 to 2026-12-13. |
| Something that went wrong on AWS? | Redshift namespace creation failed with a KMS error: the service-linked role was created in the same call and not yet visible to KMS. Read the error, confirmed the role existed afterwards, applied again, documented it as an account prerequisite. |

### Security, privacy and RWE

| Question | Answer |
| --- | --- |
| HIPAA? | Technical safeguards of 164.312 mapped to controls (`docs/security/security_and_privacy.md`); not a compliance claim — no BAA, no risk analysis, no PHI. |
| Small cells? | Counts 1–4 shown as `<5`, secondary and complementary suppression, no medians of fewer than 5 persons (ADR-006). |
| What does your RWE analysis say? | It is descriptive: follow-up, visits, HbA1c testing (MIMIC), A10 medication classes. No comparison group, no causal claims; MIMIC dates are shifted per patient, so only intervals mean something. |
| T2DM cohort definition? | First T2DM condition (201826 and valid descendants) inside an observation period; no T1DM (201254 and descendants) on or before the index date in the same period; exit at the end of the period. MIMIC 29 persons, SynPUF 67,667. |

## 4. Stories (situation → action → result → evidence)

| Story | What happened | Evidence |
| --- | --- | --- |
| Reconciliation finds an ETL defect | Writing the SQL restatement of the claims ETL showed a second visit for 48 inpatient and 7,655 outpatient claims (segment 2 named another provider) → CV-3 1.1.0, one visit per claim → 0 rows differ | `reconciliation_cms_desynpuf_sample1.md`, ADR-007 |
| DQD finds a modelling error | Observation periods ended after death because inferred supply ends extended them → CO-1 1.1.0 uses dispensing dates → 0 after death | `dqd_cdm_synpuf_review.md` |
| Same code, different platform, different IDs | Glue output had equal row counts but 7/16 equal fingerprints → the persistent key maps had not moved → `keymaps` upload → 15/16 | `glue_runs.md`, ADR-008 |
| 80 minutes to 24 seconds | RWE mart as one CTE statement → temporary tables with keys and statistics | Week 6 report |
| Silent precision loss avoided | A bare NUMERIC in Redshift is (18,0) and would have rounded HbA1c 7.2 to 7 → `double precision`; caught while porting, verified by the 81/81 comparison | `sql/gold/rwe_t2dm_redshift.sql` |
| An alert that never arrived | The e-mail subscription was not confirmed in 48 hours and SNS deleted it → re-applied, confirmed, then tested end to end with a real root sign-in | `monitoring.md`, ADR-008 |
| Least privilege tested, not assumed | The deployer could not assign its own MFA device (`iam:CreateVirtualMFADevice` denied) — expected by design; the root user did it once | ADR-008 |

## 5. Numbers to remember

| Item | Value |
| --- | --- |
| MIMIC demo CDM | 100 persons, 12 tables; condition_occurrence 3,945; measurement 107,779 |
| SynPUF Sample 1 CDM | 116,352 persons, 16 tables, 63,041,898 rows |
| Vocabulary | Athena release v5.0 29-AUG-26: 10 tables, 137,439,562 rows; concept 6,745,525; concept_ancestor 82,386,198 |
| Reconciliation | MIMIC 36/36, SynPUF 20/20, 0 rows differ |
| DQD | 2,384 checks; MIMIC 38 failed, SynPUF 159 failed, 0 errors, all explained |
| Cohort | MIMIC 29, SynPUF 67,667 persons |
| AWS | 69 resources; Glue fingerprints 10/10, 11/12, 8/8, 15/16; Redshift 81/81; Access Analyzer 0 findings; USD 2.67 |

## 6. What I would change for production

- Orchestration (Step Functions or Airflow/MWAA) instead of scripts started by hand; CI/CD that runs the tests and
  applies Terraform from a pipeline role.
- IAM Identity Center, short-lived credentials, permission boundaries; S3 data events; a signed BAA and a risk analysis.
- WebAPI with authentication and TLS, or ATLAS on a managed service; WebAPI's cohort SQL rendered for Redshift with
  SqlRender instead of a second implementation.
- Incremental CDM loads (today every build is a full rebuild; key maps already make IDs stable across rebuilds).
- Glue 6 / Spark 4 after a Spark 4.1 local image and the golden and reconciliation tests pass on it.
- Backup and restore targets, tested; separate `dev` and `prod` stacks.

## 7. How we practise

Mock interviews in the chat: one area per session (section 3), the interviewer asks follow-ups and asks for the
evidence file; answers are graded on correctness, evidence and honesty about limits. Live demos on AWS are possible
until the teardown (ATLAS stays local).
