# Runbook: MIMIC-IV Demo on FHIR, landing → Bronze → Silver → OMOP CDM 5.4 `cdm_mimic_fhir` → cross-format reconciliation

All commands run in Windows PowerShell from the repository root `D:\enterprise-healthcare-omop-rwe`. Run the steps in
order; each writes an evidence file under `docs/evidence/`, and the next step starts only if that file says **PASS**.
Decisions: ADR-009. Every step can be run again: an unchanged input gives the same data (same fingerprints).

`spark` = `docker compose -f docker/compose.yaml --profile spark run --rm spark`.

## Orchestrated run (ADR-010)

Steps 1–7 are nodes of the orchestrator's DAG (`docs/runbooks/orchestration.md`):

```powershell
.\.venv\Scripts\python.exe -m omop_lakehouse.orchestration run --source mimic_iv_fhir_demo
```

Step 1, the download, runs only with `--download`. The vocabulary snapshot of the MIMIC pipeline (its step 3) runs
before step 5; it is skipped when the same release is already there. Step 7 waits for
`docs/evidence/omop_cdm_mimic.md` with status PASS. The table stays the reference for each step and for running one
by hand.

## Prerequisites

| Prerequisite | Command or runbook | Check |
| --- | --- | --- |
| Docker Desktop running (it does not start by itself after a reboot) | `Start-Process "$env:ProgramFiles\Docker\Docker\Docker Desktop.exe"`, then `docker info --format "{{.ServerVersion}}"` | a version number, not an error |
| PostgreSQL, vocabulary `vocab`, Spark image | `docs/runbooks/cdm_ddl_execution_order.md`, `docs/runbooks/pipeline_mimic_iv_demo.md` (prerequisites) | as there |
| Vocabulary snapshot `data/silver/vocab/` | step 3 of `pipeline_mimic_iv_demo.md` (shared by both MIMIC tracks) | `docs/evidence/vocab_snapshot.md` |
| `cdm_mimic` built (only for step 7) | step 4 of `pipeline_mimic_iv_demo.md` | `docs/evidence/omop_cdm_mimic.md` PASS |

## Run order

| # | Step | Command | Evidence | Gate |
| ---: | --- | --- | --- | --- |
| 0 | Unit tests | `spark python3.11 -m pytest -q` | console | all pass (PostgreSQL tests skipped unless `OMOP_TEST_PG=1`) |
| 1 | Download (open access, ODbL) | `.\.venv\Scripts\python.exe scripts\fetch_sources.py --source mimic_iv_fhir_demo` | `data/landing/_manifests/mimic_iv_fhir_demo.json` | every data file matches the published `SHA256SUMS.txt` |
| 2 | Validate the landing files | `.\.venv\Scripts\python.exe scripts\validate_sources.py --source mimic_iv_fhir_demo` | `source_row_counts.md` | 30 NDJSON files, 928,935 resources, MimicPatient = 100 |
| 3 | Bronze | `spark python3.11 -m omop_lakehouse.ingestion.bronze --source mimic_iv_fhir_demo` | `bronze_mimic_iv_fhir_demo.md` | 30/30 PASS: resources = validated count, one resourceType per file, SHA-256 = manifest |
| 4 | Silver (FHIR adapter) | `spark python3.11 -m omop_lakehouse.silver.build --source mimic_iv_fhir_demo` | `silver_mimic_iv_fhir_demo.md` | 6/6 PASS: silver + quarantine = adapter rows, quarantine ≤ 1%; adapter accounting adds up |
| 5 | CDM tables (first time) | `.\.venv\Scripts\python.exe scripts\apply_cdm_ddl.py --step schemas`, then `--step tables --schema cdm_mimic_fhir` | `cdm_ddl_execution_log.md` | 29/29 tables |
| 6 | OMOP build and load | `spark python3.11 -m omop_lakehouse.omop.build --source mimic_iv_fhir_demo` | `omop_cdm_mimic_fhir.md` | every gate PASS; PostgreSQL rows = Parquet rows |
| 6a | Constraints (first load only) | `.\.venv\Scripts\python.exe scripts\apply_cdm_ddl.py --step primary_keys --schema cdm_mimic_fhir`, then `--step indices`, then `--step foreign_keys`; then step 6 again | `cdm_ddl_execution_log.md` | PK 23/23, indices 49/49, FK 156/156 strict; the rebuild gives the same fingerprints |
| 7 | Cross-format reconciliation | `spark python3.11 -m omop_lakehouse.quality.cross_format` | `reconcile_cdm_mimic_vs_cdm_mimic_fhir.md` | 0 unexplained rows (exit code 1 otherwise) |

Step 7 reads the published Parquet of both CDMs, not PostgreSQL (about 30 seconds of Spark work on the demo).

## Results on the project machine (2026-12-13)

| Step | Result |
| --- | --- |
| 2–3 | 30 files, 928,935 resources; Bronze 30/30 PASS |
| 4 | patients 100, admissions 275, diagnoses_icd 4,506, procedures_icd 722, labevents 107,727, prescriptions 18,087; 0 quarantined; warnings LAB-W4 9,596 (comment copied into the value), RX-W2 767 (no validityPeriod) |
| 6 | 12 tables, gates PASS; procedure_occurrence 757 (CSV 789), observation 744 (CSV 2,040), drug_era 7,542 (CSV 7,683), the other tables equal in rows to `cdm_mimic` |
| 6a | PK 23/23, indices 49/49, FK 156/156; same fingerprints after the rebuild |
| 7 | PASS, 0 unexplained rows in 11 tables |

## When a step fails

| Symptom | Cause | Fix |
| --- | --- | --- |
| CDM build FAIL: `no Silver snapshot` or `the published table is run …, the snapshot names run …` | Silver of this source last ran before Silver snapshots existed (2026-12-14), or a Silver run stopped between publishing its tables and committing the snapshot | run Silver again for every table of the source; `--allow-snapshot-mismatch` builds anyway and the evidence says so |
| Silver: tables `HELD` | another table of the run failed, or a parent was rebuilt without its children (`--tables`); nothing was published and the previous snapshot stays current | fix the failed table, or include the children named in the evidence, and run again |
| `docker` reports it cannot connect to the engine | Docker Desktop is not running | see the prerequisites |
| Step 3 skips every file | the files are already in the Bronze ledger (same SHA-256) | expected; `--force` ingests again (a new batch) |
| Silver quarantines rows with `unresolved_ref` | a resource points to a Patient, Encounter or Medication that is not in the release | read `data/quarantine/mimic_iv_fhir_demo/<table>/_reasons`; never relax the reference check |
| OMOP build FAIL on the measurement NOT NULL/varchar gate | a lab value text longer than 50 characters reached the CDM (2026-12-13: the comment copy, now rule LAB-W4 / FH-M1) | nothing was published; check `value_from_note` in Silver labevents |
| Step 7 FAIL with unexplained rows | a new build or release differs in a way no cause covers | the evidence lists, per table, the fields that differ from the nearest row of the same person (names and counts only). Find the reason in Silver for both sources first; add a cause with its origin to `config/quality/cross_format.yaml` only when it is verified, and keep its condition narrow. Never widen a condition to make the run pass |
| Step 7 stops with "cross-format config: …" | a field or decision named in the config does not exist (for example after a DDL or spec change) | fix the config; the message names the table and the field |
| Step 7 stops with "more than 2,000,000 candidate pairs" | the anchor fields of a table are too weak (a cause covers too many fields) | narrow the cause's fields |

## Not covered here

- Achilles, DataQualityDashboard and WebAPI/ATLAS have not been run on `cdm_mimic_fhir`; the R scripts take
  `--cdm cdm_mimic_fhir` but there is no evidence yet.
- No AWS deployment of this track (ADR-008 covers the CSV and claims tracks).
