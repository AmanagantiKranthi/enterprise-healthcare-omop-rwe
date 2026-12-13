# Milestone 2 report: OMOP CDM 5.4 foundation, vocabulary, staging and source-to-target mapping

| Item | Value |
| --- | --- |
| Period | 2026-12-02 to 2026-12-03 (Milestone 2; called Week 2 in older documents) |
| Roles | Claude (AI assistant) wrote most of the code and documents; the project owner reviewed the PERSON, VISIT_OCCURRENCE and CONDITION_OCCURRENCE specs (8 decisions, commit `de30144`). See `docs/project_roles.md` |
| Repository | `enterprise-healthcare-omop-rwe`, branch `main` |
| Commits | `cb1b601` … `de30144`, plus the Task 6 commit that adds this report (see `git log`) |
| Status | Tasks 1–6 complete; everything below ran on the local Docker stack. Nothing is deployed on AWS. |

Every number in this report is copied from a committed evidence file under `docs/evidence/`. Healthcare data,
vocabulary files, scan reports and tool files that hold data values are kept local and git-ignored.

## 1. Summary

- An OMOP CDM 5.4 database in PostgreSQL 16.16 with 9 schemas, built from the official OHDSI DDL in bulk-load
  order (tables → load → key checks → primary keys, indexes, foreign keys → referential-integrity validation).
- A shared Athena vocabulary (release `v5.0 29-AUG-26`): 133,344,754 rows, 10 validation checks PASS, all 22
  foreign keys validated by PostgreSQL.
- A reconciled OMOP reference dataset (OHDSI Synthea27Nj, 294,203 rows) loaded with Spark JDBC, proving the
  Spark → PostgreSQL path that Week 3 ETL uses.
- Raw sources staged as received with a SHA-256 chain of custody: MIMIC-IV Demo 2.2 (31 tables, 1,398,500 rows)
  and CMS DE-SynPUF Sample 1 (8 tables, 11,494,963 rows), both profiled with WhiteRabbit.
- Three MIMIC source-to-target mapping specs (PERSON, VISIT_OCCURRENCE, CONDITION_OCCURRENCE) reviewed at v1.0.0,
  with column-level lineage, a generated Rabbit-in-a-Hat design, and a data-level diagnosis mapping rate that
  passes the OHDSI DataQualityDashboard thresholds.

## 2. Delivery by task

| Task | Delivered | Gate | Commits | Evidence |
| --- | --- | --- | --- | --- |
| 1–2. Schemas and CDM DDL | 9 schemas from `config/cdm/schemas.yaml`; official OHDSI DDL 5.4 (5.3 for the MIMIC OMOP reference) rendered per schema with patch P-001; bulk order in the runbook | Inventory: 8 schemas PASS, `results` INFO (filled by OHDSI tools later) | `cb1b601`, `de30144` | `schema_inventory.md`, `cdm_ddl_execution_log.md`, `docs/runbooks/cdm_ddl_execution_order.md` |
| 3. Reference CDM | Synthea27Nj Parquet → `ref_synthea27nj` with Spark 3.5.6 and pgJDBC 42.7.10 (jar pinned by SHA-256): 39 tables, 294,203 rows in 24.9 s | Validator PASS: 432/432 column profiles identical; PKs 28/28; indexes 70/70; FKs 178 present, 136 validated (ADR-004) | `63a086e` | `ref_synthea27nj_load.md`, `ref_synthea27nj_validation.md` |
| 4. Vocabulary | Athena bundle v20260829 → `vocab` by server-side COPY (read-only mount): 10/10 tables, 133,344,754 rows in 2.0 min | 10 checks PASS; PKs 5/5, indexes 21/21, FKs 22/22 validated | `4433576` | `vocab_bundle_verification.md`, `vocabulary_load.md`, `vocabulary_validation_pre_keys.md`, `vocabulary_validation.md` |
| 5. Staging, profiling, mapping | `src_mimic` 31/31 and `src_cms` 8/8 staged; WhiteRabbit v1.0.0 scans; 3 YAML specs with 42 lineage links, reviewed v1.0.0; Rabbit-in-a-Hat document generated from the specs; diagnosis mapping rate | Staging PASS; CMS identity gate PASS; specs gate PASS; mapping-rate gate PASS | `779428b`, `f13550f`, `b49094e`, `2e0028d`, `de30144` | `staging_src_mimic.md`, `staging_src_cms.md`, `cms_sample_checks.md`, `whiterabbit_src_*.md`, `mapping_specs_mimic_iv_demo.md`, `mapping_rate_mimic_iv_demo.md`, `mappings/rabbit_in_a_hat/mimic_iv_demo_md/` |
| 6. Image pins and report | `postgres:16`, `eclipse-temurin:17-jre`, `python:3.11-slim-bookworm` pinned by digest; Spark image rebuilt from the pins; this report | Pin gate PASS; Spark smoke test PASS 5/5 on the rebuilt image (Python 3.11.18, Spark 3.5.6, Java 17.0.21.1) | Task 6 commit | `image_pins.md`, `spark_smoke_test.md`, ADR-003 |

## 3. Key results

| Area | Result |
| --- | --- |
| Vocabulary | 61 vocabularies, 20/20 required present, CPT4 0 (not requested); UCUM 1.8.2 (1,130 concepts); 'Maps to' 4,770,461 = 'Mapped from' 4,770,461, no non-standard or invalid targets; NDC 'Maps to' coverage 62.9% (487,956 of 775,279 valid non-standard NDC concepts) |
| Reference CDM | 42 of 178 foreign keys have orphans in the published dataset (incomplete vocabulary subset); kept NOT VALID per ADR-004 |
| MIMIC staging | 31 tables, 1,398,500 rows; SHA-256 = download manifest; database rows = file records = Week 1 counts |
| CMS staging | 8 zips, 379,065,352 bytes, SHA-256 pinned on first download and re-verified 8/8; 11,494,963 rows in 132.8 s, streamed from the zips |
| CMS sample identity | All 112,754 beneficiaries of the 2010 file are also in 2008 and 2009; all 100,138 beneficiaries with 2010 claims are in it; no claim without a beneficiary row |
| Profiling | WhiteRabbit: MIMIC 31 tables / 342 fields (all rows); CMS 8 tables / 545 fields (100,000 sampled rows per table, 79.5 s); MIN_CELL_COUNT 5 |
| Mapping specs | PERSON, VISIT_OCCURRENCE, CONDITION_OCCURRENCE v1.0.0 `reviewed`; every target column has a rule (checked against the DDL); 42 lineage links valid; all concepts valid standard concepts of the expected domain; lookup coverage 0 uncovered source values |
| Diagnosis mapping rate | 4,506 rows / 1,474 codes: source concept 100%, standard target 98.8%; projected `condition_occurrence` 3,958 rows with 54 (1.36%) concept_id 0 (DQD threshold 5%) and 0 source_concept_id 0 (threshold 10%) |
| Rabbit-in-a-Hat | 5 table arrows, 42 field arrows generated from the specs; Markdown export sanitized (no data values) |
| Code quality | ruff (E, F, W, I, B, UP, S; line length 120): 0 findings |
| Images | 3 references pinned by digest; the running `omop-postgres` container uses the pinned image; the Spark image rebuilt from the pins has the same runtime versions as the Task 3 load (Python 3.11.18, Spark 3.5.6, Java 17.0.21.1) |

## 4. Implementation status

| Capability | Implemented | Tested | Run locally | Deployed on AWS |
| --- | --- | --- | --- | --- |
| CDM schemas and DDL | Yes | Yes | Yes | No |
| Reference CDM load (Spark JDBC) | Yes | Yes | Yes | No |
| Vocabulary load and validation | Yes | Yes | Yes | No |
| Raw staging (MIMIC, CMS) | Yes | Yes | Yes | No |
| WhiteRabbit profiling | Yes | Yes | Yes | No |
| Mapping specs, Rabbit-in-a-Hat, mapping rate | Yes | Yes | Yes | No |
| OMOP ETL (PySpark) | No (Week 3) | — | — | No |
| Achilles / DataQualityDashboard on a project CDM | No | — | — | No |

## 5. Data protection controls applied

- No healthcare data, vocabulary file, scan report or Rabbit-in-a-Hat spec file in Git: `.gitignore` rules for
  `data/`, `vocab/`, Athena file names, `*.zip`, scan reports, `*.json.gz` specs and the Usagi input folder. Under
  `data/`, only empty `.gitkeep` files are tracked.
- Evidence files hold structure, counts and hashes only. WhiteRabbit runs with MIN_CELL_COUNT 5; the Rabbit-in-a-Hat
  export is sanitized (most-frequent-value column removed); source codes with frequencies stay in local files.
- Credentials only in the git-ignored `.env`; WhiteRabbit's `.ini` with the password is written to a temporary
  folder outside the repository and deleted after the scan.
- Database port bound to 127.0.0.1; vocabulary, landing data and SQL mounted read-only into the database container.
- Chain of custody: download SHA-256 (publisher checksums, pinned values, or first-download pins for CMS) →
  manifest → staging load check → table comment with the file hash.
- Downloads accept https URLs only; the JDBC jar and the container images are pinned by hash.

These are engineering controls for a portfolio project on open data; they are not a HIPAA compliance claim.

## 6. Decisions

| Decision | Where |
| --- | --- |
| OMOP CDM 5.4; separate CDM schema per source, one shared vocabulary schema | ADR-001, ADR-002 |
| Local Spark runtime with AWS Glue 5.1 versions (Python 3.11, Spark 3.5.6, Java 17) in Docker; images pinned by digest | ADR-003 |
| Third-party reference datasets: foreign keys created NOT VALID, then validated one by one; project CDMs strict | ADR-004 |
| STM: person_id = subject_id; visit_occurrence_id = hadm_id; visit_concept_id 262 when an ED registration exists, else 9201; race and ethnicity from MIMIC-IV 2.2 `race`; condition dates = visit dates; seq_num 1 = primary diagnosis; five OHDSI reference Visit targets that are not Visit-domain concepts stay 0 | Specs v1.0.0 (`review` key) |
| YAML specs are the source of truth; Rabbit-in-a-Hat arrows are generated from them | `scripts/build_riah_spec.py`, mapping runbook |
| CMS DE-SynPUF Sample 1 pulled forward from Week 4; the ETL-CMS DE_0 fixture stays the golden test input | Source registry, staging config |
| WhiteRabbit samples 100,000 rows per CMS table (v1.0.0 keeps counting every value of high-cardinality fields after its first trim) | Mapping runbook |
| Mapping-rate gate = OHDSI DataQualityDashboard v2.9.1 field thresholds | `config/mappings/coverage.yaml` |
| Lint line length 120; S608/S603 exceptions only for named scripts, with reasons | `pyproject.toml` |

## 7. Findings

- Synthea27Nj ships an incomplete vocabulary subset: 42 of 178 foreign keys have orphans.
- The OHDSI MIMIC reference maps admission and discharge locations to five concepts that are not Visit-domain
  concepts in `v5.0 29-AUG-26` (4134563, 21498751, 40482021, 4216643, 3040792).
- The CMS Sample 1 download page links the 2010 beneficiary file to a URL ending in `sample_20.zip` (OHDSI ETL-CMS
  calls it a website typo); the identity checks show the file belongs to Sample 1.
- CMS claims: inpatient 292 and outpatient 11,565 claims have `clm_from_dt` outside 2008–2010 or empty, so the
  claims specs need a start-date fallback; 2010 has no beneficiary who is not already in 2008.
- MIMIC diagnoses: 776 rows (229 codes) map only outside the Condition domain (Observation 744, Procedure 36,
  Measurement 32, Episode 4 target rows); 101 codes map to more than one standard concept. Week 3 must reproduce
  4,506 source rows = 3,958 condition rows + 816 rows in other domains − 268 one-to-many extras.
- MIMIC dates are shifted into the 2100s, so DQD plausibility checks on dates are expected to fail.
- PostgreSQL's cumulative statistics (`n_live_tup`) were empty after a container restart; `pg_class.reltuples`
  kept the values, so the inventory now reads those.

## 8. Problems found and fixed

| Problem | Cause | Fix |
| --- | --- | --- |
| Spark could not read the JDBC jar | BuildKit `ADD --chmod=644` created the parent folder with mode 644 | Folder created with mode 755 first |
| WhiteRabbit: `invalid value for parameter "TimeZone"` | pgJDBC sends the JVM zone `Asia/Calcutta` | Java runs with `-Duser.timezone=UTC` |
| Vocabulary validation took over 20 minutes | Full scans before indexes existed | Split into `pre-keys` and `post-keys` stages |
| `config/tools/` invisible to Git | Unanchored `tools/` ignore rule | Anchored to `/tools/` |
| Rabbit-in-a-Hat arrows drawn in the GUI were lost | Not in the saved spec | Arrows generated from the YAML lineage |
| Rabbit-in-a-Hat export hidden from Git | Export lands in a sub-folder named after the opened `*.json.gz` | Runbook moves the files up |
| Inventory showed 0 rows after a restart | Cumulative statistics discarded | `pg_class.reltuples` |

## 9. Open items for Week 3

1. PySpark ETL for `cdm_mimic` PERSON, VISIT_OCCURRENCE, CONDITION_OCCURRENCE from the reviewed specs, with the
   reconciliation above as its test.
2. OBSERVATION spec first among the next specs (776 diagnosis rows route there), then PROCEDURE_OCCURRENCE,
   MEASUREMENT, DRUG_EXPOSURE.
3. Usagi review of the 23 diagnosis codes without a standard 'Maps to' (local input file ready).
4. CMS claims specs and Rabbit-in-a-Hat design (Week 4 plan), golden-tested against the ETL-CMS DE_0 fixture.
5. Achilles and DataQualityDashboard on the first project CDM; ADR comparing AWS Glue 5.1 and 6.0 before AWS work.

## 10. Week 2 commits

| Commit | Date (IST) | Subject |
| --- | --- | --- |
| `cb1b601` | 2026-12-02 19:25 | Schemas, OMOP CDM table DDL (official OHDSI 5.4/5.3, patch P-001), Athena provenance |
| `63a086e` | 2026-12-03 00:22 | Task 3: Synthea27Nj reference loaded with Spark JDBC, reconciled, keys applied |
| `4433576` | 2026-12-03 01:30 | Task 4: Athena vocabulary v20260829 loaded into vocab and validated |
| `779428b` | 2026-12-03 01:57 | Task 5 part 1: staging loads, WhiteRabbit profiling, first three MIMIC mapping specs |
| `f13550f` | 2026-12-03 08:12 | Task 5 part 2: column-level lineage; Rabbit-in-a-Hat design generated from the specs |
| `b49094e` | 2026-12-03 08:37 | Task 5 part 3: CMS DE-SynPUF Sample 1 staged in src_cms and profiled |
| `2e0028d` | 2026-12-03 08:50 | Task 5 part 4: data-level vocabulary mapping rate for MIMIC diagnoses |
| `de30144` | 2026-12-03 09:11 | Tasks 1–5 close-out: specs reviewed v1.0.0, lint clean, durable schema inventory |

Week 1 for context: `8ebd778` (scaffold, source registry, verified open-data ingestion) and `2ed5c19` (Spark
runtime in Docker).
