# Runbook: OHDSI WebAPI and ATLAS on `cdm_mimic` (ADR-005)

All commands run in Windows PowerShell from the repository root. The OMOP CDM, the vocabulary and the Achilles
results must exist first (`docs/runbooks/pipeline_mimic_iv_demo.md`).

| # | Step | Command | Check |
| ---: | --- | --- | --- |
| 1 | WebAPI login (once) | `.\.venv\Scripts\python.exe scripts\init_webapi_env.py` | `.env.webapi` exists, git-ignored; the password is never printed |
| 2 | Images (once) | `docker compose -f docker/compose.yaml --profile atlas pull`, then `.\.venv\Scripts\python.exe scripts\image_pins.py pin` and `... image_pins.py check` | `docs/evidence/image_pins.md` PASS: both images pinned by digest |
| 3 | Role and schemas | `.\.venv\Scripts\python.exe scripts\setup_webapi.py roles` | `OK role ohdsi_webapi …` |
| 4 | Start | `docker compose -f docker/compose.yaml --profile atlas up -d` | containers `ohdsi-webapi`, `ohdsi-atlas` running; ports 18080 and 18081 free before |
| 5 | Results tables, record counts, source | `.\.venv\Scripts\python.exe scripts\setup_webapi.py wait results counts source` | each step `OK` (the first WebAPI start runs its Flyway migrations, 1–3 minutes) |
| 6 | Verify | `.\.venv\Scripts\python.exe scripts\setup_webapi.py verify` | `docs/evidence/webapi_atlas.md` PASS |
| 7 | Use | ATLAS at http://127.0.0.1:18081/atlas/ (WebAPI: http://127.0.0.1:18080/WebAPI/info) | Data Sources shows `MIMIC-IV Clinical Database Demo 2.2 (cdm_mimic)` |

After every Achilles run: `setup_webapi.py counts` (record counts in ATLAS come from Achilles).

Stop: `docker compose -f docker/compose.yaml --profile atlas stop ohdsi-atlas ohdsi-webapi` (the database keeps
running). WebAPI's state (cohort definitions, generation results) is in schemas `webapi` and `results` of the
project database.

## Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| WebAPI exits at start, log `password authentication failed for user "ohdsi_webapi"` | `.env.webapi` changed after `roles`, or `roles` not run | `setup_webapi.py roles` (sets the password from `.env.webapi`), then `docker compose … up -d` |
| `setup_webapi.py wait` times out | Flyway migration error or the database is down | `docker logs ohdsi-webapi --tail 100` |
| ATLAS shows "WebAPI not available" | The browser cannot reach 127.0.0.1:18080, or CORS origin differs | Open http://127.0.0.1:18081/atlas/ (not `localhost`): CORS allows exactly that origin |
| ATLAS record counts are empty | `results.achilles_result_concept_count` missing or old | `setup_webapi.py counts` |
| Port 18080 or 18081 in use | Another local tool | Change both the compose ports and `WEBAPI` / `ATLAS` / `SECURITY_ORIGIN` / `WEBAPI_URL` together |
