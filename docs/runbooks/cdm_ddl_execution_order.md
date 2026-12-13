# Runbook: OMOP CDM DDL execution order

## Official OHDSI order

`CommonDataModel::executeDdl()` (R/executeDdl.R at commit `b90ae94`) runs, in one batch:

1. DDL (create tables)
2. Primary keys
3. Foreign keys

Indices are a separate script (`writeIndex`). Its header states that primary keys are assumed
to exist before the indices are created.

## Project order (approved 2026-12-02 for bulk loading)

| # | Step | Command | Why |
| --- | --- | --- | --- |
| 1 | Create schemas | `scripts/apply_cdm_ddl.py --step schemas` | Idempotent `CREATE SCHEMA IF NOT EXISTS` + purpose comments |
| 2 | Create tables | `scripts/apply_cdm_ddl.py --step tables` | Official DDL, no constraints yet |
| 3 | Load data | Vocabulary: `scripts/load_vocabulary.py`. Reference datasets: `scripts/load_reference_cdm.py` (Spark container). Project ETL: Week 3 | Bulk loads run faster with no constraint or index maintenance |
| 4 | Check PK uniqueness and orphans | `validate_vocabulary.py --stage pre-keys`; `validate_reference_cdm.py` (checks 5 and 6) | A duplicate key or orphan is reported with counts instead of failing `ALTER TABLE` |
| 5 | Primary keys | `--step primary_keys` | Official PK script (+ patch P-001) |
| 6 | Indices | `--step indices` | Official index script; requires PKs (per its header); speeds up FK validation |
| 7 | Foreign keys | `--step foreign_keys` | Official FK script; policy per schema (`foreign_key_policy`, ADR-004) |
| 8 | Referential integrity report | `validate_vocabulary.py --stage post-keys`; `validate_reference_cdm.py` again; DQD later | Confirms constraint state and documents orphans and concept_id 0 usage |

Deviation from the official order: steps 3–4 are inserted between DDL and keys, and indices run
before foreign keys. The SQL statements themselves are the official ones.

## Foreign-key policy

Set per schema in `config/cdm/schemas.yaml` and applied by `scripts/apply_cdm_ddl.py --step foreign_keys`:

| Policy | Used for | Behaviour |
| --- | --- | --- |
| `strict` (default) | `cdm_mimic`, `cdm_mimic_fhir`, `cdm_synpuf`, `cdm_synthea` (built by this project) | Official FK script in one transaction; any orphan row fails the whole step |
| `not_valid_then_validate` | `ref_synthea27nj` (third-party reference) | Every FK created `NOT VALID`, then each FK `VALIDATE`d on its own; FKs with orphans stay `NOT VALID` (ADR-004) |

A failed FK step logs PostgreSQL's message with key values removed (`Key (col)=(value not logged)`).

## Vocabulary load: `vocab` from Athena v20260829 (run 2026-12-03)

The Athena files are licensed: they stay in `vocab/athena_v20260829/` (git-ignored) and are mounted
read-only into PostgreSQL at `/vocab`. Only counts, IDs and versions are written to `docs/evidence/`.

```powershell
docker compose -f docker/compose.yaml up -d omop-postgres     # vocab mount, shm_size 1gb, bulk-load settings
.\.venv\Scripts\python.exe scripts\load_vocabulary.py --release athena_v20260829
.\.venv\Scripts\python.exe scripts\validate_vocabulary.py --release athena_v20260829 --stage pre-keys
.\.venv\Scripts\python.exe scripts\apply_cdm_ddl.py --step primary_keys --schema vocab
.\.venv\Scripts\python.exe scripts\apply_cdm_ddl.py --step indices --schema vocab
.\.venv\Scripts\python.exe scripts\apply_cdm_ddl.py --step foreign_keys --schema vocab
.\.venv\Scripts\python.exe scripts\validate_vocabulary.py --release athena_v20260829 --stage post-keys
```

| Step | Result on the project machine | Evidence |
| --- | --- | --- |
| Load (server-side COPY, one transaction per table) | 9 files, 133,344,754 rows, file lines = database rows for every table, 2.0 min | `docs/evidence/vocabulary_load.md` |
| Validation, pre-keys | Gate PASS: release `v5.0 29-AUG-26`, 61 vocabularies, 20/20 required, UCUM 1.8.2, 5/5 PK candidates unique, concept 0 and 756265 present | `docs/evidence/vocabulary_validation_pre_keys.md` |
| Primary keys | 5/5 (P-001 included), 1.6 s | `docs/evidence/cdm_ddl_execution_log.md` |
| Indices | 21/21 (31 statements including `CLUSTER`), 246.7 s | same log |
| Foreign keys (`strict`) | 22/22 validated by PostgreSQL, 79.9 s | same log |
| Validation, post-keys | Gate PASS: 3 natural keys without duplicates; 0 standard concepts with an `invalid_reason`; valid 'Maps to' 4,770,461 = 'Mapped from'; 0 'Maps to' targets that are not valid standard concepts | `docs/evidence/vocabulary_validation.md` |

Bundle contents not loaded: `CONCEPT_METADATA.csv` and `CONCEPT_RELATIONSHIP_METADATA.csv` (CDM 5.5
tables) and `PACK_CONTENT.csv` have no table in OMOP CDM 5.4. `source_to_concept_map` has no file and
stays empty until the project adds its own mappings. CPT4 is not in the bundle (0 concepts; it needs a UMLS
licence).

'Maps to' coverage of valid non-standard source concepts (input for the source-to-target mapping):
ICD10CM 99.7%, ICD9CM 99.9%, ICD10PCS 100%, ICD9Proc 99.1%, HCPCS 97.9%, **NDC 62.9%**. NDC codes in the
claims data (CMS DE-SynPUF) will therefore need a mapping-rate report and a rule for unmapped codes
(`concept_id 0`).

## Vocabulary refresh: a new Athena release over a loaded CDM (Week 4 Task 2b)

A refresh replaces every vocabulary table while `cdm_mimic` holds data that points at it. `load_vocabulary.py`
refuses to run while `vocab` has foreign keys, and PostgreSQL refuses to `TRUNCATE` `vocab.concept` while a CDM
foreign key references it, so the constraints come off first and go back in the approved order afterwards.
Concept IDs are never deleted from the OHDSI vocabularies (a retired concept keeps its row with an
`invalid_reason`), so the strict foreign keys of `cdm_mimic` must validate against the new release; if one does
not, the step fails in one transaction and reports it.

The new bundle goes to its own folder, so the old one stays for a rollback: `vocab\athena_v<YYYYMMDD>`, or with a
suffix when Athena serves the same release with other vocabularies (`athena_v20260829_onc`, Week 4 Task 2b). Record
the bundle in `config/sources/source_registry.yaml` (`athena_vocabulary`: zip name, bytes, SHA-256 from the
verification, folder; the old bundle under `previous`) before the validation, whose first check compares them.

```powershell
# 0. new release extracted to vocab\athena_v<YYYYMMDD>; prove the files came from the zip
.\.venv\Scripts\python.exe scripts\verify_vocab_bundle.py --zip "<zip path>" --dir vocab\athena_v<YYYYMMDD>
# 1. constraints off (each step one transaction per schema; a second run is skipped)
.\.venv\Scripts\python.exe scripts\apply_cdm_ddl.py --step foreign_keys --schema cdm_mimic vocab --drop
.\.venv\Scripts\python.exe scripts\apply_cdm_ddl.py --step indices --schema vocab --drop
.\.venv\Scripts\python.exe scripts\apply_cdm_ddl.py --step primary_keys --schema vocab --drop
# 2. load and validate the new release
.\.venv\Scripts\python.exe scripts\load_vocabulary.py --release athena_v<YYYYMMDD>
.\.venv\Scripts\python.exe scripts\validate_vocabulary.py --release athena_v<YYYYMMDD> --stage pre-keys
# 3. constraints back, vocabulary first, then the CDM (strict)
.\.venv\Scripts\python.exe scripts\apply_cdm_ddl.py --step primary_keys --schema vocab
.\.venv\Scripts\python.exe scripts\apply_cdm_ddl.py --step indices --schema vocab
.\.venv\Scripts\python.exe scripts\apply_cdm_ddl.py --step foreign_keys --schema vocab
.\.venv\Scripts\python.exe scripts\validate_vocabulary.py --release athena_v<YYYYMMDD> --stage post-keys
.\.venv\Scripts\python.exe scripts\apply_cdm_ddl.py --step foreign_keys --schema cdm_mimic
```

Then everything that read the old release runs again, in this order: `custom_mappings.py` (the reviewed custom map
is checked against the new release and written again), vocabulary snapshot (it copies the custom map; it rewrites
when the release string changes, and a bundle of the same release needs `--force`), `mapping_rate.py` (new
projections; they become the reconciliation's expected values), OMOP build, reconciliation, Achilles,
DataQualityDashboard.

Rollback: the previous release stays in `vocab\athena_v20260829`. Put its `previous` entry back as the registry's
current bundle, then steps 1–3 with that release name restore it; a failed load leaves a mix of releases and must be
rolled back before any build. `cdm_synpuf` and `cdm_synthea` have no
constraints yet; the reference schemas carry their own vocabulary tables and are not touched.

`cdm_source`: the vocabulary schema has no `cdm_source` table. Each CDM built by this project writes its
`cdm_source` row in its ETL (Week 3) with `vocabulary_version` read from `vocab.vocabulary`
(`vocabulary_id = 'None'`, currently `v5.0 29-AUG-26`) and `cdm_version_concept_id = 756265`
(present in this release: vocabulary `CDM`, domain `Metadata`, standard).

**Why the validator has two stages.** The first version ran every check before any index existed,
including duplicate checks on the 79-million-row `concept_ancestor` and 22 orphan scans that PostgreSQL's
own FK validation repeats. It ran for more than 20 minutes and was cancelled. `--stage pre-keys` now runs
only the checks that are cheap without indexes; `--stage post-keys` runs the rest and reads FK results
from `pg_constraint.convalidated` instead of scanning again.

## Reference dataset load: `ref_synthea27nj` (run 2026-12-02/03)

```powershell
docker compose -f docker/compose.yaml --profile spark run --rm spark python3.11 scripts/load_reference_cdm.py --schema ref_synthea27nj
.\.venv\Scripts\python.exe scripts\validate_reference_cdm.py --schema ref_synthea27nj
.\.venv\Scripts\python.exe scripts\apply_cdm_ddl.py --step primary_keys --schema ref_synthea27nj
.\.venv\Scripts\python.exe scripts\apply_cdm_ddl.py --step indices --schema ref_synthea27nj
.\.venv\Scripts\python.exe scripts\apply_cdm_ddl.py --step foreign_keys --schema ref_synthea27nj
.\.venv\Scripts\python.exe scripts\validate_reference_cdm.py --schema ref_synthea27nj
```

| Step | Result on the project machine | Evidence |
| --- | --- | --- |
| Load (Spark 3.5.6, Java 17.0.21.1, pgJDBC 42.7.10) | 39 tables, 294,203 rows, source = database for every table, 24.9 s | `docs/evidence/ref_synthea27nj_load.md` |
| Validation before keys | Gate PASS; 432/432 column profiles identical; 28/28 PK candidates unique; 136/178 FKs without orphans | (report overwritten by the last run) |
| Primary keys | 28/28 | `docs/evidence/cdm_ddl_execution_log.md` |
| Indices | 70/70 (102 statements including `CLUSTER`) | same log |
| Foreign keys | 178/178 created `NOT VALID`; 136 validated; 42 left `NOT VALID` | same log |
| Validation after keys | Gate PASS; PostgreSQL `VALIDATE` agrees with the orphan query for all 178 FKs | `docs/evidence/ref_synthea27nj_validation.md` |

**Reloading.** The loader refuses to run while the schema has foreign keys, because `NOT VALID` FKs still
check new rows. List the FKs to drop, review, then run the output:

```sql
SELECT format('ALTER TABLE %s DROP CONSTRAINT %I;', k.conrelid::regclass, k.conname)
FROM pg_constraint k JOIN pg_namespace n ON n.oid = k.connamespace
WHERE n.nspname = 'ref_synthea27nj' AND k.contype = 'f';
```

### Finding: the Synthea27Nj vocabulary subset is incomplete (dataset limitation, not a load error)

- `concept` has 2,294 rows; `domain`, `concept_class`, `relationship`, `concept_ancestor`, `concept_synonym`
  are empty; `vocabulary` has one row (`None`).
- 42 of 178 FKs have orphans: 38 point at `concept.concept_id` (19 of them only because `concept_id 0` is
  absent; others include gender 8507/8532, type concepts such as 32869 and 38000267, and
  `cdm_version_concept_id` 756265), and one each at `domain`, `vocabulary`, `concept_class`, `relationship`.
- `concept_relationship`: 130,705 of 266,588 rows reference concepts outside the subset (in both
  `concept_id_1` and `concept_id_2`).
- Use this schema as a reference for structure, row counts and clinical values. Vocabulary-dependent work
  (concept names, hierarchies, DQD vocabulary checks) needs the full Athena vocabulary.

## Project ETL load: `cdm_mimic` from MIMIC-IV Demo (run 2026-12-03)

First load into the empty tables, then the constraints (steps 3 to 7 above); every later run reloads with the
constraints in place:

```powershell
docker compose -f docker/compose.yaml --profile spark run --rm spark python3.11 -m omop_lakehouse.omop.build --source mimic_iv_demo
.\.venv\Scripts\python.exe scripts\apply_cdm_ddl.py --step primary_keys --schema cdm_mimic
.\.venv\Scripts\python.exe scripts\apply_cdm_ddl.py --step indices --schema cdm_mimic
.\.venv\Scripts\python.exe scripts\apply_cdm_ddl.py --step foreign_keys --schema cdm_mimic
docker compose -f docker/compose.yaml --profile spark run --rm spark python3.11 -m omop_lakehouse.omop.build --source mimic_iv_demo
```

| Step | Result on the project machine | Evidence |
| --- | --- | --- |
| Build and load (no constraints yet) | 21/21 gates PASS; cdm_source 1, person 100, observation_period 100, visit_occurrence 275, condition_occurrence 3,958; PostgreSQL rows = Parquet rows | `docs/evidence/omop_cdm_mimic.md`, run manifest `20261203T075422Z-bbc7d8f3` |
| Primary keys | 23/23 | `docs/evidence/cdm_ddl_execution_log.md` |
| Indices | 49/49 (71 statements including `CLUSTER`) | same log |
| Foreign keys (`strict`) | 156/156 validated: every concept ID exists in `vocab.concept`, no orphan inside the CDM | same log |
| Rebuild with the constraints in place | PASS; the five tables have the same fingerprints as the first load | run manifest `20261203T075525Z-fece99f2` |

How a reload works with the foreign keys in place (atomic since Week 4): Spark writes every table into shadow
tables in `cdm_mimic_load` (created `LIKE` the CDM tables: same columns, types and NOT NULL, no keys), and their row
counts must equal the Parquet files. Then ONE transaction empties every table of `cdm_mimic` in one `TRUNCATE`
(PostgreSQL refuses to truncate a referenced table unless the referencing table is truncated in the same statement;
this ETL owns `cdm_mimic`) and copies the shadow tables in, parents before children (`cdm_source`, `person`,
`observation_period`, `visit_occurrence`, `condition_occurrence`). The foreign keys are checked on the way in, and
any error rolls the whole transaction back, so `cdm_mimic` shows the old content or the new content, never a mix.
The shadow tables are dropped after the commit; after a failed load they stay in `cdm_mimic_load` for inspection
until the next run replaces them. The CDM keys are deterministic and fit `integer` (see "Known issue" below: not a
problem for this project's own ETL).

## Project ETL load: `cdm_mimic_fhir` from MIMIC-IV Demo on FHIR (run 2026-12-13)

The same patients as `cdm_mimic`, built from the FHIR R4 release (ADR-009). The schemas `cdm_mimic_fhir` and
`cdm_mimic_fhir_load` were added to `config/cdm/schemas.yaml` and rendered with `scripts/render_cdm_ddl.py`; the
load works as for `cdm_mimic` (shadow tables in `cdm_mimic_fhir_load`, one transaction). Full pipeline:
`docs/runbooks/pipeline_mimic_iv_fhir_demo.md`.

```powershell
.\.venv\Scripts\python.exe scripts\apply_cdm_ddl.py --step schemas
.\.venv\Scripts\python.exe scripts\apply_cdm_ddl.py --step tables --schema cdm_mimic_fhir
docker compose -f docker/compose.yaml --profile spark run --rm spark python3.11 -m omop_lakehouse.omop.build --source mimic_iv_fhir_demo
.\.venv\Scripts\python.exe scripts\apply_cdm_ddl.py --step primary_keys --schema cdm_mimic_fhir
.\.venv\Scripts\python.exe scripts\apply_cdm_ddl.py --step indices --schema cdm_mimic_fhir
.\.venv\Scripts\python.exe scripts\apply_cdm_ddl.py --step foreign_keys --schema cdm_mimic_fhir
docker compose -f docker/compose.yaml --profile spark run --rm spark python3.11 -m omop_lakehouse.omop.build --source mimic_iv_fhir_demo
```

| Step | Result on the project machine | Evidence |
| --- | --- | --- |
| Tables | 29/29 | `docs/evidence/cdm_ddl_execution_log.md` |
| First build | FAIL, nothing published: the measurement NOT NULL/varchar gate rejected 853 rows (lab comments copied into the value; fixed in Silver, FH-M1) | run manifest `20261213T094954Z-0afdcb3c` |
| Build and load | every gate PASS; 12 tables; PostgreSQL rows = Parquet rows | `docs/evidence/omop_cdm_mimic_fhir.md` |
| Primary keys, indices, foreign keys (`strict`) | 23/23, 49/49 (71 statements), 156/156 | `docs/evidence/cdm_ddl_execution_log.md` |
| Rebuild with the constraints in place | PASS, the same fingerprints as the first load | run manifest `20261213T101025Z-f770df95` |

## Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| `PermissionError: [Errno 13] Permission denied: '/opt/spark-jars/postgresql-42.7.10.jar'` in the spark container | `ADD --chmod=644` created the missing parent folder with mode 644 (no `x`), so the non-root `spark` user could not enter it. Confirmed with `docker run --rm --user root omop-spark:3.5.6-py3.11 ls -ld /opt/spark-jars` → `drw-r--r--` | `RUN mkdir -p -m 755 /opt/spark-jars` before the `ADD` (in the Dockerfile since 2026-12-03) |
| `LOAD FAILED: ... already has N foreign keys` | Loading is a pre-constraint step | Drop the FKs (query above), reload, re-run steps 4–8 |
| A validation query runs far longer than expected | Large scans without indexes, or a client stopped with Ctrl+C while its query keeps running in PostgreSQL | Cancel server-side queries: `docker exec omop-postgres psql -U omop_admin -d omop -c "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE datname = 'omop' AND state = 'active' AND pid <> pg_backend_pid();"` |
| FK step fails with `Key (...)=(value not logged) is not present in table ...` | Orphan rows under the `strict` policy | Run the validator to see which FKs and why; fix the ETL (project schemas) or record a policy decision (reference schemas) |

## Rendering

`scripts/render_cdm_ddl.py` reads `config/cdm/schemas.yaml` and the vendored official files in
`sql/ddl/postgresql/<version>/`, and writes `sql/ddl/postgresql/rendered/<schema>/`:

| Schema | CDM | Table set | Tables | PKs | Indices | FKs |
| --- | --- | --- | --- | --- | --- | --- |
| vocab | 5.4 | vocabulary | 10 | 5 (incl. P-001) | 31 | 22 |
| cdm_mimic, cdm_mimic_fhir, cdm_synpuf, cdm_synthea | 5.4 | clinical | 29 each | 23 | 71 | 156 (102 point at `vocab`) |
| ref_synthea27nj | 5.4 | all | 39 | 28 (incl. P-001) | 102 | 178 |
| ref_mimic_omop | 5.3 | all | 37 | 26 | 102 | 157 |

The indices counts include the official `CLUSTER` statements.

## Project patch P-001: vocabulary primary key (CDM 5.4)

- **Problem:** the official 5.4 PostgreSQL primary-key script has no key on
  `vocabulary.vocabulary_id`, but the official 5.4 constraint script adds two foreign keys that
  reference it (`concept.vocabulary_id`, `source_to_concept_map.target_vocabulary_id`).
  PostgreSQL rejects them: `there is no unique constraint matching given keys for referenced
  table "vocabulary"`. Reproduced on PostgreSQL 16 on 2026-12-02.
- **Evidence:** the 5.4 field-level spec marks `vocabulary_id` `isPrimaryKey = FALSE`, while 5.3
  (`xpk_vocabulary`) and 5.5 mark it as the primary key. The same 5.4 PK script is present at
  release tag `v5.4.3` and at commit `b90ae94`.
- **Fix:** add `ALTER TABLE <schema>.vocabulary ADD CONSTRAINT xpk_vocabulary PRIMARY KEY
  (vocabulary_id);` to the rendered PK step for 5.4 schemas that hold vocabulary tables.
  Marked `PROJECT PATCH P-001` in the rendered SQL. The vendored official files are unchanged.

## Known issue for Week 3

The official DDL types every `*_id` as `integer`. The OHDSI MIMIC OMOP reference uses signed
64-bit hashed `person_id` values, which do not fit. Loading `ref_mimic_omop` will need a
documented type change for its ID columns. This project's own ETL will issue keys that fit
`integer`.
