# Runbook: running the pipeline with the orchestrator (Dagster, ADR-010)

The orchestrator runs the steps of `pipeline_mimic_iv_demo.md`, `pipeline_mimic_iv_fhir_demo.md`,
`pipeline_cms_desynpuf.md`, `atlas_webapi.md` and `rwe_t2dm.md` as one DAG, with retries, failure notifications and
restart from the failed step. Each step is the same command those runbooks give, so every step can still be run by
hand. All commands: Windows PowerShell at the repository root.

## One-time setup

| What | Command | Check |
| --- | --- | --- |
| Dagster in the host `.venv` (Python 3.12) | `.\.venv\Scripts\python.exe -m pip install -r requirements.txt` | `.\.venv\Scripts\python.exe -m dagster --version` prints 1.13.33 |
| The project package in the host `.venv`, editable (the orchestrator imports `omop_lakehouse`; PySpark stays in the container) | `.\.venv\Scripts\python.exe -m pip install --no-deps -e .` | `.\.venv\Scripts\python.exe -m omop_lakehouse.orchestration list` prints the DAG; `pip check` names only `pyspark` as missing, which is expected on the host |
| Spark image with the test dependencies | `docker compose -f docker/compose.yaml --profile spark build spark` | as in `ci_local_checks.md` |
| The prerequisites of the pipeline runbooks | PostgreSQL running, schemas, vocabulary, staging, images, landing files | each runbook's prerequisites table |

The Dagster instance (run history, event logs) lives in `data/_dagster` (git-ignored); the command line creates it
with `config/orchestration/dagster.yaml` on first use. Step logs and attempt records go to
`data/_orchestration/<pipeline run id>/`.

## The DAG

`.\.venv\Scripts\python.exe -m omop_lakehouse.orchestration list` prints the 17 nodes, what each waits for and the
runtime per source (`-` = not applicable, passed over). The partition of a run is the source:

| Source (partition) | Nodes that run |
| --- | --- |
| `mimic_iv_demo` | landing, bronze, silver, vocab_snapshot, cdm_tables, cdm_build, constraints, reconcile, achilles, dqd, dqd_report, services_up, webapi_source, cohort, rwe (+ mapping_specs with `--validate-specs`) |
| `mimic_iv_fhir_demo` | landing, bronze, silver, vocab_snapshot, cdm_tables, cdm_build, constraints, reconcile (cross-format; needs `omop_cdm_mimic.md` PASS) |
| `etl_cms_de0` | bronze, silver, cdm_build (Parquet only), reconcile (golden test) |
| `cms_desynpuf_sample1` | services_down (WebAPI and ATLAS stopped for memory), landing, bronze, silver, cdm_tables, cdm_build (needs `golden_etl_cms_de0.md` PASS), constraints, reconcile, achilles, dqd, dqd_report, services_up, webapi_source, cohort, rwe (+ mapping_specs) |

The commands, timeouts, retry settings and restart reasons are in `config/orchestration/pipeline.yaml`.

## Commands

| Task | Command |
| --- | --- |
| Run one source | `.\.venv\Scripts\python.exe -m omop_lakehouse.orchestration run --source mimic_iv_demo` |
| See the commands without running them | `... run --source cms_desynpuf_sample1 --dry-run` |
| Run parameters | `--download` (fetch the source again), `--validate-specs` (mapping-spec gates), `--force-bronze`, `--force-vocab` |
| Only some nodes | `... run --source mimic_iv_demo --steps reconcile achilles` |
| Restart a failed run from the failed step | `... resume --run-id <run id printed by the failed run>` |
| Several sources, one after the other (backfill) | `... backfill --sources etl_cms_de0 cms_desynpuf_sample1` (stops at the first failure unless `--continue-on-failure`) |
| Report of a run and its re-executions | `... report --run-id <id> [--evidence docs/evidence/<name>.md]` |
| Dagster UI (runs, logs, re-execute, backfills) | `$env:DAGSTER_HOME = "$PWD\data\_dagster"; .\.venv\Scripts\dagster.exe dev -m omop_lakehouse.orchestration.definitions`, then http://127.0.0.1:3000 |

Exit code 0 when the run (every run of a backfill) succeeded, 1 when a run failed, 2 for an error in the catalog or
an unknown source.

## What happens when a step fails

1. The step's output is classified. **Transient** means one of the following: the command timed out, docker could
   not start or keep the container (exit 125, 137, 143), or the output shows a lost connection (`Connection refused`,
   the Docker engine not reachable, the Spark JVM gone). Everything else is **permanent**: a failed gate (the steps
   exit 1 after writing their evidence) or a programming error.
2. A transient failure is retried with exponential backoff. The delay before retry n is (2^n − 1) × `delay_seconds`
   ± `delay_seconds` (default 30 s, so about 30 s, then 90 s; 2 retries). A permanent failure, a missing
   precondition (`requires_evidence`) and a refused manual restart are not retried.
3. When the last attempt fails, the run stops: nodes that wait for the failed one do not start. The failure goes to
   every notifier in the catalog:
   - an ERROR log line;
   - `data/_orchestration/alerts.jsonl`;
   - a webhook, if `OMOP_ALERT_WEBHOOK_URL` is set (HTTPS only; Slack and Teams incoming webhooks accept the
     payload).
   The event holds run ids, source, step, attempts, exit code, classification and the last output line, no data.
4. Fix the cause and restart from the failed step with `resume --run-id <id>`. Steps that succeeded are not run
   again. Every node is marked `restart: safe` in the catalog, with the reason (atomic publish, one-transaction
   loads, ledger, DDL that skips existing objects). A node marked `restart: manual` would refuse to run in a
   re-execution until `--confirm-manual-restart` is given.

After the retries, the command line's summary shows Dagster's `Exceeded max_retries`; the cause is in the alert and
in the attempt logs. Read a failed step's own log in `data/_orchestration/<pipeline run id>/<source>.<step>.attempt<n>.log`, then its
evidence file (the pipeline runbooks' troubleshooting tables apply unchanged).

## Run ids

Every command of one pipeline run gets the following variables (also passed into the containers):
- `OMOP_PIPELINE_RUN_ID`: the Dagster root run id, unchanged by re-executions;
- `OMOP_ORCHESTRATOR_RUN_ID`: the id of this run or re-execution;
- `OMOP_PIPELINE_STEP` and `OMOP_SOURCE`.

The Spark steps write the pipeline run id into their run manifest (`data/_runs/*.manifest.json`,
`pipeline_run_id`) and into every JSON log line, next to their own run id. A step's own run id still names its
Bronze batch and published run.

## Concurrency and memory

The steps of a run execute one after another in one process (Dagster in-process executor), and the command line
runs one source at a time. Runs started from the UI wait in a queue limited to one run
(`config/orchestration/dagster.yaml`). The Spark, HADES and PostgreSQL containers share one machine: Sample 1
needs the WebAPI and ATLAS containers stopped (node `services_down`, started again by `services_up`).

## Backfills

A backfill runs the job for several partitions, that is several sources, for example after a vocabulary refresh or
a change to the CDM build. The sources are static extracts and the pipeline has full rebuilds only (no incremental
loads), so there is no time-based backfill: re-running a partition rebuilds that source. The command line backfill
runs the sources one after the other. A Dagster backfill from the UI does the same through the run queue, which needs
`dagster dev` (it starts the daemon).

## Not covered

- One-time prerequisites are not nodes: database schemas and vocabulary load, staging schemas, image builds, Athena
  downloads, Usagi review, and the WebAPI registration of a source (`setup_webapi.py roles results source`,
  `atlas_webapi.md`). They stay in their runbooks. The node `webapi_source` runs `setup_webapi.py wait counts
  verify`: the record counts follow every Achilles run.
- No schedule or sensor: runs are started by hand or from the UI.
- AWS: the Glue jobs are still started by `scripts/aws_glue.py`. AWS Step Functions was evaluated (ADR-010) and is
  **not deployed**.
- `dagster dev` is for one machine; it is not a production deployment of Dagster.

## Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| `catalog: unknown source 'x'` | the source is not a partition | `list` shows the sources |
| The first docker step (Spark, HADES, WebAPI) fails with `failed to connect to the docker API` or `error during connect`, after its retries | Docker Desktop is not running | `docker desktop start`, then `resume` |
| The command line stops before any step with `ImportError: DLL load failed while importing _cache_key_cy: An Application Control policy has blocked this file.` | Windows Application Control (Smart App Control or an organisation policy) blocks SQLAlchemy's compiled extensions; Dagster's run storage imports SQLAlchemy. Seen on the project machine on 2026-12-14 (SQLAlchemy 2.1.10) | Leave the control on. Replace SQLAlchemy with the pure-Python wheel of the same version (`pip show sqlalchemy`): `.\.venv\Scripts\python.exe -m pip download sqlalchemy==<version> --no-deps --only-binary=:all: --platform any --python-version 3.12 -d logs\wheels`, then `.\.venv\Scripts\python.exe -m pip install --force-reinstall --no-deps logs\wheels\sqlalchemy-<version>-py3-none-any.whl`. Check: `.\.venv\Scripts\python.exe -c "import sqlalchemy.sql._cache_key_cy as m; print(m.__file__)"` prints a `.py` path. Repeat after a Dagster upgrade that brings another SQLAlchemy |
| A step fails with `needs docs/evidence/... with status PASS` | a precondition step has not passed (golden test, `cdm_mimic`) | run that source first, then `resume` |
| `run <id> is SUCCESS; only a failed run is re-executed from failure` | resume of a run that did not fail | start a new run |
| A timed-out container is still running | the command was killed, but the container survived | the runner removes `omop-<step>-<run>-a<n>` with `docker rm -f`; check with `docker ps` |
| A run ends with `DagsterExecutionInterruptedError` ("Execution was interrupted unexpectedly"), and no alert is sent | an interrupt (Ctrl+C) reached the orchestrator, also during a retry wait; Dagster marks the run failed without running the failure hook. Seen on 2026-12-14 | `resume --run-id <id>`. Do not press Ctrl+C or select text in the window of a running run; read progress from `data/_orchestration/<pipeline run id>/steps.jsonl` or the Dagster UI |
| Dagster prints `DAGSTER_HOME` warnings | the variable is not set for `dagster dev` | set it as in the Commands table |
