# Enterprise Healthcare Lakehouse – OMOP CDM v5.4 & Real-World Evidence

An end-to-end healthcare data engineering project: raw EHR and claims data move through
Bronze → Silver → OMOP CDM v5.4 → data quality gate → Gold, with OHDSI tools
(Athena, WhiteRabbit, Rabbit-in-a-Hat, Usagi, Achilles, DataQualityDashboard, ATLAS) and an
AWS deployment path (S3, Glue, Glue Data Catalog, Redshift, Terraform).

> Status: **Week 1 — open sources downloaded, verified and validated locally (2026-12-02).** Nothing below is claimed as done unless the evidence column says so.

## Evidence table

| Capability | Implemented | Tested | Run locally | Deployed on AWS | Evidence |
| --- | --- | --- | --- | --- | --- |
| Local environment inventory | Yes | — | Yes | — | `docs/environment.md` |
| Source registry with pinned checksums | Yes | Yes | Yes | — | `config/sources/source_registry.yaml` |
| Open-dataset download with SHA-256 verification | Yes | Yes: 5 sources, 0 checksum mismatches | Yes | — | `scripts/fetch_sources.py` |
| Source validation and row counts | Yes | Yes: 8 of 8 reference counts match | Yes | — | `docs/evidence/source_row_counts.md` |
| MIMIC raw demo vs OHDSI OMOP demo patient overlap | Yes | Yes: 100 / 100 / 100 identical | Yes | — | `docs/evidence/mimic_patient_overlap.md` |
| Spark runtime in Docker (Python 3.11, Spark 3.5.6, Java 17; Glue 5.1 versions) | Yes | Yes: smoke test 5/5 | Yes | — | `docker/spark/Dockerfile`, `scripts/spark_smoke_test.py`, ADR-003 |
| Bronze ingestion | No | — | — | — | — |
| Source-to-target mapping (STCM) | No | — | — | — | — |
| OMOP CDM v5.4 ETL (MIMIC-IV demo) | No | — | — | — | — |
| Claims ETL (CMS DE-SynPUF) | No | — | — | — | — |
| Achilles / DQD runs | No | — | — | — | — |
| Type 2 diabetes RWE cohort | No | — | — | — | — |
| AWS infrastructure (Terraform) | No | — | — | — | — |

## Data sources

| Track | Source | Nature | Access |
| --- | --- | --- | --- |
| A – EHR (primary) | MIMIC-IV Clinical Database Demo 2.2 | Real, de-identified | Open (ODbL) |
| B – Claims | CMS DE-SynPUF (DE_0 fixture, then Sample 1) | Synthetic | Open (public use) |
| C – RWE population | Synthea, generated locally | Synthetic | Open (Apache-2.0 software) |
| D – Reference | OHDSI Eunomia (MIMIC demo OMOP, GiBleed, Synthea27Nj) | Pre-converted OMOP | Open |

Full MIMIC-IV is credentialed and is **not** used unless access is confirmed.
See `config/sources/source_registry.yaml` for licences, versions and checksums.

## Data policy

- No dataset, vocabulary file or derived healthcare data is ever committed (`.gitignore`).
- Datasets are fetched by script; every file is verified with SHA-256 and recorded in a manifest.
- Credentialed or licensed sources are never downloaded by script.
- This project uses HIPAA-aligned controls; it does **not** claim HIPAA compliance or certification.

## Quick start (Windows PowerShell 5.1)

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe scripts\fetch_sources.py --list
.\.venv\Scripts\python.exe scripts\fetch_sources.py --all
.\.venv\Scripts\python.exe scripts\validate_sources.py
.\.venv\Scripts\python.exe scripts\check_mimic_overlap.py
```

## Architecture decisions

See `docs/adr/`.
