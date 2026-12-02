# ADR-004: Foreign-key policy for third-party reference datasets

- Status: Accepted (2026-12-03)
- Deciders: project owner

## Context

- Reference schemas hold OMOP data converted by others (OHDSI Eunomia). The project loads them to compare
  with its own ETL output. It does not own them and does not repair them.
- `ref_synthea27nj`: the official CDM 5.4 DDL defines 178 foreign keys. The validator's orphan check found
  42 with orphan rows, because the dataset ships an incomplete vocabulary subset (see the runbook finding and
  `docs/evidence/ref_synthea27nj_validation.md`).
- The official FK script runs as one transaction, so with orphans PostgreSQL rejects the whole step
  (reproduced: `Key (gender_concept_id)=(...) is not present in table "concept"`).

## Options

| Option | Result | Assessment |
| --- | --- | --- |
| A. Create every FK `NOT VALID`, then `VALIDATE` each FK on its own | All 178 FKs exist; the validated flag records which hold | Keeps the specified structure and records the data's state |
| B. Create only the FKs without orphans | 136 FKs; 42 missing from the schema | Structure differs from the specification |
| C. No FKs on reference schemas | Report only | Loses database-enforced metadata |
| D. Repair the data (e.g. add missing concepts) | All FKs validate | Rejected: the schema would no longer be the published dataset |

## Decision

Option A, set per schema in `config/cdm/schemas.yaml` (`foreign_key_policy: not_valid_then_validate`) and
applied by `scripts/apply_cdm_ddl.py --step foreign_keys`.

- A `NOT VALID` foreign key is recorded and enforced for new or changed rows, but existing rows are not
  checked; `pg_constraint.convalidated` shows whether it has been validated.
- Schemas built by this project (`cdm_mimic`, `cdm_synpuf`, `cdm_synthea`) keep the default `strict`
  policy: every FK must validate or the step fails.

## Consequences

- `ref_synthea27nj` on 2026-12-03: 178/178 FKs present, 136 validated, 42 `NOT VALID`. PostgreSQL's
  `VALIDATE` results agree with the validator's orphan query for all 178 FKs.
- Reloading requires dropping the FKs first; the loader refuses to run while FKs exist.
- Joins over the 42 `NOT VALID` relationships (for example type concepts to `concept`) can return no row in
  this dataset; vocabulary-dependent analysis uses the full Athena vocabulary instead.
