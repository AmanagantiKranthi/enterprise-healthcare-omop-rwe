# Runbook: Type 2 diabetes cohort and descriptive RWE report (ADR-005, ADR-006)

Prerequisites: `omop-postgres` running with `cdm_mimic` built and the vocabulary loaded; WebAPI and ATLAS running
with source `MIMIC` (`docs/runbooks/atlas_webapi.md`, steps 1-6).

| # | Step | Command | Check |
| ---: | --- | --- | --- |
| 1 | Cohort definition into WebAPI | `.\.venv\Scripts\python.exe scripts\cohorts.py upsert` | `OK t2dm: definition <id> created/updated/unchanged`; `sql/cohorts/t2dm.sql` written |
| 2 | Generate on `MIMIC` | `.\.venv\Scripts\python.exe scripts\cohorts.py generate` | `OK t2dm: … generated on MIMIC` (rows in `results.cohort`) |
| 3 | Second implementation | `.\.venv\Scripts\python.exe scripts\cohorts.py check` | `PASS t2dm`, differences `0/0`; `docs/evidence/cohort_t2dm.md` |
| 4 | Gold mart | `.\.venv\Scripts\python.exe scripts\rwe_t2dm.py build` | `OK gold.t2dm_patient: cohort definition <id>, <n> rows` |
| 5 | Report and checks | `.\.venv\Scripts\python.exe scripts\rwe_t2dm.py report` | every check `PASS`; `docs/evidence/rwe_t2dm.md` |

Steps 1-3 and 4-5 can each be run again; the mart replaces the rows of its cohort definition in one transaction.
After a CDM rebuild or a vocabulary refresh, run 2-5 again (the cohort and the mart are derived data).

Reading the report: counts 1-4 are `<5`, `hidden` marks a second suppressed cell, `-` marks a percentage or median
not shown for fewer than 5 persons. The numbers describe one small demo cohort; they are not estimates for any
population and say nothing about causes or treatment effects (ADR-006).

## Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| `rwe_t2dm.py build`: `expected 1 WebAPI cohort definition named …, found 0` | Cohort not created, or the name in `config/cohorts/t2dm.json` changed after `upsert` | `cohorts.py upsert generate` |
| `rwe_t2dm.py build`: `no rows in results.cohort` | Cohort not generated on this database | `cohorts.py generate` |
| Check "One row per cohort person" FAIL | A cohort person has no `cdm_mimic.person` row, or the mart is older than the cohort | Run `build report` again; if it still fails, compare `results.cohort` with `cdm_mimic.person` |
| Check "ATC and LOINC concept ids match" FAIL | Vocabulary release changed a concept id | Update `ATC`/`HBA1C` in `scripts/rwe_t2dm.py` and the lists in `sql/gold/rwe_t2dm.sql` together (a unit test keeps them equal) |
