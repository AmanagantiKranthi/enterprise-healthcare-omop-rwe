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
| 3 | Load data | Reference datasets: `scripts/load_reference_cdm.py` (Spark container). Project ETL: Week 3 | Bulk loads run faster with no constraint or index maintenance |
| 4 | Check PK uniqueness and orphans | `scripts/validate_reference_cdm.py` (checks 5 and 6) | A duplicate key or orphan is reported with counts instead of failing `ALTER TABLE` |
| 5 | Primary keys | `--step primary_keys` | Official PK script (+ patch P-001) |
| 6 | Indices | `--step indices` | Official index script; requires PKs (per its header); speeds up FK validation |
| 7 | Foreign keys | `--step foreign_keys` | Official FK script; policy per schema (`foreign_key_policy`, ADR-004) |
| 8 | Referential integrity report | `scripts/validate_reference_cdm.py` again; DQD later | Confirms constraint state and documents orphans and concept_id 0 usage |

Deviation from the official order: steps 3–4 are inserted between DDL and keys, and indices run
before foreign keys. The SQL statements themselves are the official ones.

## Foreign-key policy

Set per schema in `config/cdm/schemas.yaml` and applied by `scripts/apply_cdm_ddl.py --step foreign_keys`:

| Policy | Used for | Behaviour |
| --- | --- | --- |
| `strict` (default) | `cdm_mimic`, `cdm_synpuf`, `cdm_synthea` (built by this project) | Official FK script in one transaction; any orphan row fails the whole step |
| `not_valid_then_validate` | `ref_synthea27nj` (third-party reference) | Every FK created `NOT VALID`, then each FK `VALIDATE`d on its own; FKs with orphans stay `NOT VALID` (ADR-004) |

A failed FK step logs PostgreSQL's message with key values removed (`Key (col)=(value not logged)`).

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

## Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| `PermissionError: [Errno 13] Permission denied: '/opt/spark-jars/postgresql-42.7.10.jar'` in the spark container | `ADD --chmod=644` created the missing parent folder with mode 644 (no `x`), so the non-root `spark` user could not enter it. Confirmed with `docker run --rm --user root omop-spark:3.5.6-py3.11 ls -ld /opt/spark-jars` → `drw-r--r--` | `RUN mkdir -p -m 755 /opt/spark-jars` before the `ADD` (in the Dockerfile since 2026-12-03) |
| `LOAD FAILED: ... already has N foreign keys` | Loading is a pre-constraint step | Drop the FKs (query above), reload, re-run steps 4–8 |
| FK step fails with `Key (...)=(value not logged) is not present in table ...` | Orphan rows under the `strict` policy | Run the validator to see which FKs and why; fix the ETL (project schemas) or record a policy decision (reference schemas) |

## Rendering

`scripts/render_cdm_ddl.py` reads `config/cdm/schemas.yaml` and the vendored official files in
`sql/ddl/postgresql/<version>/`, and writes `sql/ddl/postgresql/rendered/<schema>/`:

| Schema | CDM | Table set | Tables | PKs | Indices | FKs |
| --- | --- | --- | --- | --- | --- | --- |
| vocab | 5.4 | vocabulary | 10 | 5 (incl. P-001) | 31 | 22 |
| cdm_mimic, cdm_synpuf, cdm_synthea | 5.4 | clinical | 29 each | 23 | 71 | 156 (102 point at `vocab`) |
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
