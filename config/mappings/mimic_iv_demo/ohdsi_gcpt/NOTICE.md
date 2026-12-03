# Third-party mapping files: OHDSI/MIMIC custom mappings

The CSV files in this folder are copied unmodified from the OHDSI MIMIC-IV to OMOP ETL:

| Item | Value |
| --- | --- |
| Repository | https://github.com/OHDSI/MIMIC |
| Commit | `d209ed37bcc533a69923dfd413fb15d53a6dad58` (2025-10-20), folder `custom_mapping_csv/` |
| Licence | Apache License 2.0; a copy is in `LICENSE` next to this file |
| Copyright | the OHDSI MIMIC ETL authors |
| Changes | none: byte-identical copies, SHA-256 pinned in `config/mappings/custom_mappings.yaml` |

They map MIMIC-IV local codes and labels (lab item ids, units, drug labels, routes, insurance, marital status,
language, DRG descriptions) to OMOP concept ids. They contain no patient data. This project does not load them into
the shared vocabulary schema: `scripts/custom_mappings.py` checks every target against the project's vocabulary
release and writes the result as OMOP SOURCE_TO_CONCEPT_MAP rows
(`config/mappings/mimic_iv_demo/source_to_concept_map.csv`).
