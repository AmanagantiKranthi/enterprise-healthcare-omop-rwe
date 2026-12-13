# Design FAQ: decisions, trade-offs and known limits

Questions a reviewer is likely to ask about this repository, answered with pointers to the code and the committed
evidence. First written 2026-12-13 (Milestone 8) as interview preparation and rewritten the same day as a neutral FAQ.
Every number here is in a committed evidence file under `docs/evidence/`; the evidence file wins if the two differ.

## Scope and provenance

- A **portfolio project** on open (MIMIC-IV Demo, ODbL), synthetic (CMS DE-SynPUF, Synthea) and reference (Eunomia)
  data. It is not production work and handled no PHI.
- Built with an AI assistant: Claude wrote most of the code, configuration and documentation and proposed most design
  decisions; the project owner set the scope, approved plans and handled the accounts. Who decided, wrote and reviewed
  what, milestone by milestone, is recorded in `docs/project_roles.md`.
- The README evidence table separates what was **implemented, tested, run locally and deployed on AWS**, column by
  column. The AWS stack runs in a personal account and is removed at the end of the project
  (`docs/runbooks/aws_teardown.md`); the evidence stays.
- No HIPAA compliance claim: HIPAA-aligned technical safeguards on non-PHI data (`docs/security/security_and_privacy.md`).

## Architecture in seven steps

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

## Questions and answers

### OMOP CDM and vocabularies

| Question | Answer |
| --- | --- |
| Why CDM 5.4 and not 5.5? | Tool support: Achilles, DQD 2.9.1 and WebAPI 2.x support 5.4; 5.5 was not confirmed for them when inspected. The version is a configuration value (ADR-001). |
| Standard vs source concept? | The source code keeps its source concept in `*_source_concept_id`; the `Maps to` relationship gives the standard concept in `*_concept_id`; no valid standard mapping → `concept_id` 0 with the source value kept. |
| How is the target table decided? | By the domain of the standard concept, not the source table (decision D6): an ICD code that maps to a Measurement concept goes to MEASUREMENT. Device and Episode targets are counted, not written, in the MIMIC ETL (D7). |
| How are "Type 2 diabetes and its descendants" found? | `concept_ancestor` from 201826, keeping valid descendants; the same pattern for ATC drug classes (A10 and subclasses). |
| How is OBSERVATION_PERIOD built? | MIMIC: from the earliest to the latest event of the person (spec `observation_period`). Claims: from enrolled months, extended by dispensing dates, not by inferred supply ends (CO-1 1.1.0, found by DQD). |
| What is a key map and why is it persistent? | Surrogate keys for visits and care sites are kept in a map keyed by the source identity, so a rebuild or a new platform gives the same IDs (ADR-007 CK-1). Moving to Glue without the maps gave 7/16 equal fingerprints; with them 15/16. |
| How are unmapped codes handled? | Mapping-rate analysis per vocabulary (`scripts/mapping_rate.py`); Usagi review of unmapped diagnoses (23 decisions); the OHDSI/MIMIC custom mappings as SOURCE_TO_CONCEPT_MAP (3,901 rows, every target valid and standard). |
| CPT-4? | Not loaded without a UMLS licence: CPT-4 codes keep concept 0 and their source value. On claims this makes HbA1c testing unmeasurable — stated as a limit, not hidden. |

### ETL and source-to-target mapping

| Question | Answer |
| --- | --- |
| What is in a mapping spec? | Column-level lineage: target column, source columns, rule, decision ids, version and review state (`draft` → `reviewed` → `tested`), with who reviewed and who approved it. A gate checks every spec against the DDL, the staging data and the vocabulary; 0 uncovered source values. |
| How is the ETL idempotent? | Every run has a run id and a manifest; outputs are written to a staging location and published atomically (local folder rename, S3 pointer `_current.json`, PostgreSQL reload through a shadow schema in one transaction). A rerun with the same input gives the same fingerprints. |
| Incremental ingestion / CDC? | Bronze is file-level change capture: the SHA-256 ledger skips files already ingested and picks up changed ones. Row-level CDC is not implemented; the sources are batch extracts. |
| What happens to bad rows? | Silver rules route them to quarantine with a reason; warnings keep the row and flag it. 0 quarantined in both sources; warnings counted in the evidence. |
| What happens on a schema change at the source? | The Silver schema contract stops the run; the change becomes a reviewed spec version, never a silent pass-through. |
| How is the ETL shown to be right? | Independent restatement: the whole ETL rewritten in SQL on the raw staging schema and compared row by row both ways (MIMIC 36/36 checks, SynPUF 20/20, 0 rows differ). Plus the golden test against ETL-CMS's expected output, strict foreign keys and DQD. |

### Data quality and OHDSI tools

| Question | Answer |
| --- | --- |
| DQD results? | MIMIC: 2,384 checks, 38 failed, 0 errors; SynPUF: 159 failed (154 sex-plausibility from the synthesis, CPT-4 completeness, 68 persons without observable time). Each failure has a written explanation (`docs/quality/`). |
| Did DQD find a real defect? | Yes: observation periods extended past death by inferred drug supply ends (624 periods) → CO-1 1.1.0, now 0. |
| WhiteRabbit privacy? | `MIN_CELL_COUNT` 5, enforced by the script; scan reports stay local. |
| Rabbit-in-a-Hat? | The ETL design document is generated from the YAML specs (36 table / 248 field arrows), so it never drifts from the code. |
| Cohort as code? | The CIRCE JSON is in Git; a script creates or updates it in WebAPI, generates it on each source and compares it with a second, hand-written SQL implementation (0 differences on both). |

### Spark and engineering

| Question | Answer |
| --- | --- |
| Which Spark tuning was needed? | SynPUF Silver killed the JVM (5 GB heap in a 6 GB container) → 4 GB heap, 64 shuffle partitions, `local[4]`. Glue: 10 G.1X workers and 144 partitions for SynPUF. Large cached plans ran out of memory → intermediates written to Parquet. |
| Which SQL performance problem came up? | The RWE mart as one statement with CTEs ran over 80 minutes on 67,667 persons (no statistics, every drug exposure expanded over `concept_ancestor`); staged temporary tables with keys and statistics: 24 seconds, same rows. |
| How is it tested? | Unit tests in the Spark container (framework, lookups, transforms, suppression rules, AWS helpers with fakes), integration tests on a throwaway PostgreSQL, ruff with security rules. |
| Which session settings matter? | UTC time zone and ANSI mode in every Spark session, so dates and casts behave the same locally and on Glue. |

### AWS

| Question | Answer |
| --- | --- |
| Why Glue 5.1 and not 6.0? | 5.1 is the runtime of the local image (Spark 3.5.6, Python 3.11), so the tested code is the deployed code; Glue 6 means Spark 4 and needs its own tests first. Flex is cheaper for batch (USD 0.29 vs 0.44 per DPU-hour in Mumbai). |
| S3 has no rename — how is publishing atomic? | Each run writes `<table>/run=<id>/`; publishing writes one small `_current.json` pointer (a single PUT); readers follow it; the previous run stays for rollback (AW-12). |
| How is Redshift loaded? | Official OHDSI Redshift DDL; `COPY ... FORMAT AS PARQUET` through a manifest of the published run's files; vocabulary from the Athena files as gzip parts through a manifest (82 million rows in 14 s); FLOAT columns through a NUMERIC(38,10) staging table because the Parquet keeps decimals. |
| How is Redshift shown to be right? | Row counts per table = local PostgreSQL; the cohort and the mart compared column by column with aggregates that also catch values moved between rows (sum of person_id × value): 9/9 and 81/81. |
| Security on AWS? | Two customer managed keys, SSE-KMS only, TLS only, public access blocked, versioning; multi-region CloudTrail with validation; least-privilege service roles; Redshift private, Data API with a Redshift-managed secret; alerts; Access Analyzer 0 findings. |
| Cost control? | Estimate before every apply; budget USD 20 with alerts; Redshift 4/4 RPU and a daily usage limit; Glue Flex, small worker counts, one concurrent run. Actual: USD 2.67 to 2026-12-13. |
| What went wrong on AWS? | Redshift namespace creation failed with a KMS error: the service-linked role was created in the same call and not yet visible to KMS. The error was read, the role confirmed to exist afterwards, the apply repeated, and the role documented as an account prerequisite. |

### Security, privacy and RWE

| Question | Answer |
| --- | --- |
| HIPAA? | Technical safeguards of 164.312 mapped to controls (`docs/security/security_and_privacy.md`); not a compliance claim — no BAA, no risk analysis, no PHI. |
| Small cells? | Counts 1–4 shown as `<5`, secondary and complementary suppression, no medians of fewer than 5 persons (ADR-006). |
| What does the RWE analysis show? | It is descriptive: follow-up, visits, HbA1c testing (MIMIC), A10 medication classes. No comparison group, no causal claims; MIMIC dates are shifted per patient, so only intervals mean something. |
| How is the T2DM cohort defined? | First T2DM condition (201826 and valid descendants) inside an observation period; no T1DM (201254 and descendants) on or before the index date in the same period; exit at the end of the period. MIMIC 29 persons, SynPUF 67,667. |

## Incidents and what they changed

| Incident | Situation → action → result | Evidence |
| --- | --- | --- |
| Reconciliation finds an ETL defect | Writing the SQL restatement of the claims ETL showed a second visit for 48 inpatient and 7,655 outpatient claims (segment 2 named another provider) → CV-3 1.1.0, one visit per claim → 0 rows differ | `reconciliation_cms_desynpuf_sample1.md`, ADR-007 |
| DQD finds a modelling error | Observation periods ended after death because inferred supply ends extended them → CO-1 1.1.0 uses dispensing dates → 0 after death | `dqd_cdm_synpuf_review.md` |
| Same code, different platform, different IDs | Glue output had equal row counts but 7/16 equal fingerprints → the persistent key maps had not moved → `keymaps` upload → 15/16 | `glue_runs.md`, ADR-008 |
| 80 minutes to 24 seconds | RWE mart as one CTE statement → temporary tables with keys and statistics | `docs/reports/2026-12-04_m6_claims_cms_synpuf.md` |
| Silent precision loss avoided | A bare NUMERIC in Redshift is (18,0) and would have rounded HbA1c 7.2 to 7 → `double precision`; caught while porting, verified by the 81/81 comparison | `sql/gold/rwe_t2dm_redshift.sql` |
| An alert that never arrived | The e-mail subscription was not confirmed in 48 hours and SNS deleted it → re-applied, confirmed, then tested end to end with a real root sign-in | `monitoring.md`, ADR-008 |
| Least privilege tested, not assumed | The deployer could not assign its own MFA device (`iam:CreateVirtualMFADevice` denied) — expected by design; the root user did it once | ADR-008 |

## Known limits and what would change for production

- Orchestration (Step Functions or Airflow/MWAA) instead of scripts started by hand; CI/CD that runs the tests and
  applies Terraform from a pipeline role.
- IAM Identity Center, short-lived credentials, permission boundaries; S3 data events; a signed BAA and a risk analysis.
- WebAPI with authentication and TLS, or ATLAS on a managed service; WebAPI's cohort SQL rendered for Redshift with
  SqlRender instead of a second implementation.
- Incremental CDM loads (today every build is a full rebuild; key maps already make IDs stable across rebuilds).
- Glue 6 / Spark 4 after a Spark 4.1 local image and the golden and reconciliation tests pass on it.
- Backup and restore targets, tested; separate `dev` and `prod` stacks.
- Human code review: apart from the spec reviews of Milestones 2–3, no human review of the code is recorded
  (`docs/project_roles.md`).
