# ADR-002: Dataset tracks and one CDM schema per source

- Status: Accepted (2026-12-02)
- Deciders: project owner

## Decision

| Track | Dataset | Role |
| --- | --- | --- |
| A – EHR (primary) | MIMIC-IV Clinical Database Demo 2.2 (raw) | Source-to-OMOP ETL, reconciled against OHDSI's MIMIC OMOP demo (same 100 subject_ids verified during research) |
| B – Claims | CMS DE-SynPUF: DE_0 fixture, then Sample 1 | Claims ETL with golden expected output |
| C – RWE | Synthea population generated locally | Type 2 diabetes cohort analytics |
| D – Reference | Eunomia: MIMIC demo OMOP, GiBleed, Synthea27Nj | Validation and tool smoke tests |

Each source population gets its own CDM schema (`cdm_mimic`, `cdm_synpuf`, `cdm_synthea`) sharing
one vocabulary schema. Populations are never linked at patient level.

## Pending inputs (do not block development)

- Full MIMIC-IV credentialed access: not confirmed; integration stays optional.
- Athena account and UMLS API key: not confirmed; start with freely licensed vocabularies,
  CPT4 only after UMLS access and licence approval.
