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
| 3 | Load data | per-source loaders | Bulk loads run faster with no constraint or index maintenance |
| 4 | Check PK uniqueness | validation SQL (before step 5) | A duplicate key is reported with its value instead of failing `ALTER TABLE` |
| 5 | Primary keys | `--step primary_keys` | Official PK script (+ patch P-001) |
| 6 | Indices | `--step indices` | Official index script; requires PKs (per its header); speeds up FK validation |
| 7 | Foreign keys | `--step foreign_keys` | Official FK script; PostgreSQL validates every existing row |
| 8 | Referential integrity report | validation SQL + DQD | Documents orphans and concept_id 0 usage |

Deviation from the official order: steps 3–4 are inserted between DDL and keys, and indices run
before foreign keys. The SQL statements themselves are the official ones.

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
