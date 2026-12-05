# Runbook: OHDSI WebAPI and ATLAS on `cdm_mimic` (ADR-005)

All commands run in Windows PowerShell from the repository root. The OMOP CDM, the vocabulary and the Achilles
results must exist first (`docs/runbooks/pipeline_mimic_iv_demo.md`).

| # | Step | Command | Check |
| ---: | --- | --- | --- |
| 1 | WebAPI login (once) | `.\.venv\Scripts\python.exe scripts\init_webapi_env.py` | `.env.webapi` exists, git-ignored; the password is never printed |
| 2 | Images (once) | `docker compose -f docker/compose.yaml --profile atlas pull`, then `.\.venv\Scripts\python.exe scripts\image_pins.py pin` and `... image_pins.py check` | `docs/evidence/image_pins.md` PASS: both images pinned by digest |
| 3 | Role and schemas | `.\.venv\Scripts\python.exe scripts\setup_webapi.py roles` | `OK role ohdsi_webapi …` |
| 4 | Start | `docker compose -f docker/compose.yaml --profile atlas up -d` | containers `ohdsi-webapi`, `ohdsi-atlas` running; port 18081 free before |
| 5 | Results tables, record counts, source | `.\.venv\Scripts\python.exe scripts\setup_webapi.py wait results counts source` | each step `OK` (the first WebAPI start runs its Flyway migrations, 1–3 minutes) |
| 6 | Verify | `.\.venv\Scripts\python.exe scripts\setup_webapi.py verify` | `docs/evidence/webapi_atlas.md` PASS |
| 7 | Use | ATLAS at http://127.0.0.1:18081/atlas/ (WebAPI behind it: http://127.0.0.1:18081/WebAPI/info) | Data Sources shows `MIMIC-IV Clinical Database Demo 2.2 (cdm_mimic)` |
| 8 | Cohorts | `.\.venv\Scripts\python.exe scripts\cohorts.py upsert generate check` | each cohort `PASS`; `docs/evidence/cohort_<key>.md` |
| 9 | Second source: CMS DE-SynPUF (Week 6) | after Achilles on `cdm_synpuf` (`docs/runbooks/pipeline_cms_desynpuf.md`): `.\.venv\Scripts\python.exe scripts\setup_webapi.py --source SYNPUF roles results counts source verify` | `docs/evidence/webapi_atlas_synpuf.md` PASS; Data Sources shows `CMS DE-SynPUF Sample 1, synthetic (cdm_synpuf)` |
| 10 | Cohorts on SYNPUF | `.\.venv\Scripts\python.exe scripts\cohorts.py --source SYNPUF generate check` | `docs/evidence/cohort_<key>_synpuf.md` PASS |

Cohort definitions are kept in Git as `config/cohorts/<key>.json` (CIRCE expression). `upsert` creates or updates
the WebAPI definition with the same name (unchanged files are not saved again; the WebAPI description ends with the
file's SHA-256) and writes the OHDSI SQL WebAPI generates to `sql/cohorts/<key>.sql`. `check` compares
`results.cohort` with a second implementation, `sql/cohorts/<key>_check.sql`, row by row. A definition changed in
ATLAS is overwritten by the next `upsert`: change the JSON (ATLAS → Export → JSON) instead.

Each source has its own CDM and results schema (`setup_webapi.SOURCES`: MIMIC → `cdm_mimic`, `results`; SYNPUF →
`cdm_synpuf`, `results_synpuf`) and shares `vocab` and `webapi_temp`; `--source` (default MIMIC) chooses it in
`setup_webapi.py`, `cohorts.py` and `rwe_t2dm.py`. One cohort definition is generated on each source into that
source's `cohort` table.

After every Achilles run: `setup_webapi.py [--source KEY] counts` (record counts in ATLAS come from Achilles).

Stop: `docker compose -f docker/compose.yaml --profile atlas stop ohdsi-atlas ohdsi-webapi` (the database keeps
running). WebAPI's state (cohort definitions, generation results) is in schemas `webapi` and `results` of the
project database.

## Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| WebAPI exits at start, log `password authentication failed for user "ohdsi_webapi"` | `.env.webapi` changed after `roles`, or `roles` not run | `setup_webapi.py roles` (sets the password from `.env.webapi`), then `docker compose … up -d` |
| `setup_webapi.py wait` times out | Flyway migration error or the database is down | `docker logs ohdsi-webapi --tail 100` |
| ATLAS shows "Unable to connect to an instance of the WebAPI" | WebAPI still starting, or ATLAS' nginx cannot reach `ohdsi-webapi` | Wait for `setup_webapi.py wait`, then reload the page (seen once after a restart: a reload fixed it); `docker logs ohdsi-atlas --tail 50` |
| ATLAS opens a "License Agreement" dialog (SNOMED International SNOMED CT Browser and HemOnc) | ATLAS 2.15.0 asks every browser to accept it before use, and again 30 days after an acceptance (ATLAS `js/config/terms-and-conditions.js`) | The user reads it and decides; no script or agent accepts it. Reject leaves the ATLAS pages unusable; `scripts/cohorts.py` and `setup_webapi.py` use WebAPI directly and do not need it |
| ATLAS record counts are empty | `results.achilles_result_concept_count` missing or old | `setup_webapi.py counts` |
| `cohorts.py check` FAIL, rows only in SQL or only in WebAPI | The JSON and `<key>_check.sql` disagree, or the cohort was generated before the last `upsert` | Run `upsert generate check` together; then compare the two definitions rule by rule |
| `cohorts.py generate` fails, `failMessage` in the output | SQL error on the source, often a missing results table | `setup_webapi.py results`; `docker logs ohdsi-webapi --tail 100` |
| Port 18081 in use | Another local tool | Change the compose port and `WEBAPI` / `ATLAS` / `SECURITY_ORIGIN` / `WEBAPI_URL` together |
