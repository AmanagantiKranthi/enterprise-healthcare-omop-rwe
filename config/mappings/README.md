# Source-to-target mapping specs (STM)

One YAML file per OMOP CDM target table and source, for example `mimic_iv_demo/person.yaml`. A spec is the
contract the ETL (Week 3, PySpark) implements and the tests check. Specs are validated by
`scripts/validate_mapping_specs.py` against the rendered OMOP CDM DDL, the staging schema and the vocabulary.

| Key | Meaning |
| --- | --- |
| `spec`, `source`, `version` | Target table, source id (`config/staging/sources.yaml`), spec version |
| `status` | `draft` → `reviewed` → `implemented` → `tested` |
| `target` | CDM version, schema and table |
| `grain` | What one target row represents |
| `source_tables` | Every staging table and field the spec reads (checked against the database) |
| `references` | Official sources the rules follow, pinned to a commit |
| `profiling` | Facts from WhiteRabbit and the vocabulary that shaped the rules |
| `fields` | One entry per target column (all columns, checked against the DDL): `rule`, `from` (column-level lineage: the source fields the value is derived from), optional `note`, `concept` |
| `derived` | Named intermediate values used by several rules |
| `concepts` | Named standard concepts used by rules |
| `lookups` | Source value → concept tables: `source`, `match` (`equals` or `prefix`), `values`, `unmapped_to_zero`, `otherwise`, `default`, `reference_candidates` |
| `decisions` | Design choices with the reason, numbered (P-1, V-2, …) |
| `quality_checks` | What the ETL tests must prove |

Every `{concept_id, domain}` in a spec must be a valid standard concept of that domain in the loaded
vocabulary. `reference_candidates` are targets copied from a reference ETL that are not used until the
validator shows they fit.

Delta specs (`mimic_iv_fhir_demo/`, ADR-009): the FHIR track maps the same patients as `mimic_iv_demo`, so each of
its specs names a base spec (`based_on`: spec and version) and lists only the fields whose rule differs
(`fhir_changes`, each with its decision id) and the FH-* `decisions`; every other rule of the base spec applies.
`scripts/validate_mapping_specs.py` does not read this format yet; the build and the cross-format reconciliation
(`config/quality/cross_format.yaml`) are their checks so far.

`config/mappings/coverage.yaml` is not a spec: it restates each spec's concept-matching rule in machine-readable form for
`scripts/mapping_rate.py` (data-level mapping coverage, gated by OHDSI DataQualityDashboard thresholds).
