# ADR-010: Orchestration with Dagster; AWS Step Functions evaluated, not deployed

- Status: Accepted (2026-12-14)
- Decided by: the project owner approved the plan on 2026-12-14 (Dagster, the full DAG, Step Functions evaluated
  only, a failure-recovery demonstration on the project machine, partitions = sources), as proposed by Claude
- Author and implementer: Claude (AI assistant); roles per milestone in `docs/project_roles.md`
- Addresses: hiring-manager audit finding H2 (about 16 manually started steps across Spark, Python and R; no DAG,
  retries or failure alerts)
- Runbook: `docs/runbooks/orchestration.md`

## Context

- The pipeline runbooks list the steps of each source in order. A person starts each step and reads its evidence
  before the next one. Sample 1 alone has 16 steps.
- The steps run in four runtimes on one Windows 11 machine: the host `.venv` (Python 3.12 scripts), the Spark
  container, the HADES container (R: Achilles, DataQualityDashboard) and docker itself (WebAPI and ATLAS containers).
- Every step already has a command-line entry point that exits non-zero when it fails (gate FAIL or error). Every
  step can be run again safely (atomic publish, one-transaction loads, the Bronze ledger, DDL that skips existing
  objects).
- Memory is the binding limit: Sample 1 needs a 4g Spark heap with WebAPI and ATLAS stopped.

## Options

| Option | For | Against |
| --- | --- | --- |
| Dagster (open source, local) | Runs as a native Python process on the Windows host and starts the containers with the docker CLI. Jobs can run in-process, so CI tests run real DAG executions without a server. Built in: RetryPolicy (delay, exponential backoff, jitter), re-execution from failure, static partitions and backfills, failure hooks. Local storage is SQLite | About 100 transitive packages (about 108 MB). Less common in job postings than Airflow |
| Apache Airflow | The most common orchestrator; managed on AWS (MWAA) | Its documentation supports Windows only through WSL2 or Linux containers. A containerised scheduler that starts the Spark and HADES containers needs the Docker socket and host paths (docker-in-docker). Scheduler + API server + metadata database compete with Spark and PostgreSQL for memory. Backfills are built around time intervals; this project's partitions are sources |
| AWS Step Functions | Serverless; native Glue integration; retries and catch per state | Covers only the AWS part (Glue Silver and CDM steps, Redshift loads). The R tools, WebAPI and the local PostgreSQL CDMs stay outside it. A second framework (see below) |
| Keep the runbooks (no orchestrator) | Nothing new to learn | The finding stays: manual starts, no retries, no alerts |

## Decisions

| Id | Decision | Why |
| --- | --- | --- |
| OR-1 | Dagster 1.13.33, on the host `.venv`; the `dagster-webserver` UI is optional | Fits the Windows host and the docker-CLI steps, in-process tests, needed features built in (Options) |
| OR-2 | One job, `omop_pipeline`, generated from a declarative catalog (`config/orchestration/pipeline.yaml`). 17 nodes with their dependencies; per source, the commands of the nodes that apply; a node a source does not list is passed over. Each node runs the existing entry point, unchanged | One file maps the runbooks to the DAG and can be reviewed in a diff; entry points stay reusable by hand, on Glue and in tests |
| OR-3 | Retry transient failures only: timeout, exit 125/137/143, output with a lost-connection pattern. Exponential backoff with jitter: delay (2^n − 1) × 30 s ± 30 s, 2 retries by default (1 for Achilles and DQD, 3 for starting WebAPI). A failed gate or a programming error fails at once (`dagster.Failure(allow_retries=False)`) | Retrying a failed gate gives the same result and hides the failure for minutes. A killed JVM, a restarting database or Docker are the failures a retry can fix (`pipeline_cms_desynpuf.md` troubleshooting) |
| OR-4 | A failed step stops the run (downstream nodes do not start). Its final failure, after retries, goes to configurable notifiers: log, a local JSON-lines file, an HTTPS webhook whose URL comes from an environment variable | The pipeline runbooks already require "the next step starts only on PASS". A webhook reaches Slack or Teams without new dependencies or stored secrets |
| OR-5 | One pipeline run id for every step: the Dagster root run id, passed as `OMOP_PIPELINE_RUN_ID`. `common/runlog.py` records it in each run manifest and log line, next to the step's own run id | Correlates the manifests, logs and evidence of one pipeline run, also across re-executions. The steps keep their own run ids, which name Bronze batches and published runs |
| OR-6 | Restart from the failed step through Dagster re-execution (`resume`). Every node declares `restart: safe` or `manual`, with the reason; a manual node needs explicit confirmation in a re-execution. All 17 nodes are safe today | "Where safe" becomes a stated property of each node, with its reason, instead of an assumption |
| OR-7 | Parameters in the run config (`download`, `validate_specs`, `force_bronze`, `force_vocab`, `dry_run`), node selection, partitions = sources. A backfill runs several sources | The sources are static extracts with full rebuilds (audit H3). There is no time dimension to backfill, so a backfill re-runs chosen sources, for example after a vocabulary refresh |
| OR-8 | One run at a time and one step at a time: in-process executor, run queue limit 1 (`config/orchestration/dagster.yaml`) | Memory (Context); the containers share one machine |
| OR-9 | AWS Step Functions: evaluated (below), not deployed | Only part of the DAG runs on AWS, and the AWS stack is due for teardown at the end of Milestone 8 |

## AWS Step Functions evaluation

What would map to a state machine:
- The Glue steps (`silver`, `omop`, `omop_claims`) as Glue `startJobRun.sync` tasks. Each task would have a `Retry`
  (error names, interval, backoff rate, maximum attempts, jitter) and a `Catch` that publishes to the existing SNS
  alert topic.
- The Redshift loads (`scripts/aws_redshift.py`: `COPY` statements through the Redshift Data API) as SDK-integration
  tasks with a status poll.
- Inputs as state data: source, bundle, git commit; the execution name as the pipeline run id.

What would not map:
- Bronze upload: it is a local upload to S3.
- Achilles and DQD: R in the local HADES image; on AWS they would need ECS or Batch.
- WebAPI, ATLAS and the local PostgreSQL CDMs.

The DAG would therefore be split: Step Functions for the AWS segment, Dagster for the rest.

Trade-offs:
- For Step Functions: serverless, no host to keep running, IAM-scoped, and execution history in the console.
- Against Step Functions:
  - a second definition of part of the DAG to keep in step with the catalog;
  - IAM, Terraform and cost for a stack that is to be torn down;
  - the Glue job's own `max_retries` (0) and the state machine's retries must not stack.

If AWS becomes the main runtime:
- Generate the state-machine definition from `config/orchestration/pipeline.yaml`, so one file stays the source.
- Deploy it with Terraform (`aws_sfn_state_machine`). Its role would allow `glue:StartJobRun`, `GetJobRun`,
  `GetJobRuns` and `BatchStopJobRun` (the AWS example policy for a Glue `.sync` task), the Redshift Data API calls
  of the load step, and `sns:Publish` to the alert topic.
- Alternatively, keep one orchestrator by letting Dagster start the Glue jobs.
- Nothing of this is implemented or deployed.

## Consequences

- New dependencies:
  - `dagster`, pinned in `requirements.txt` (host) and `docker/spark/requirements-spark.txt` (tests, mypy and
    coverage in the image and CI);
  - `dagster-webserver`, host only.
  - pip-audit covers both: no known vulnerabilities on 2026-12-14.
- New code in `src/omop_lakehouse/orchestration/`:
  - `catalog.py` and `runner.py`: catalog, command runner and failure classification, without Dagster;
  - `notify.py`: notifiers;
  - `definitions.py`: the Dagster job;
  - `__main__.py`: the command line.
  - Tested in `tests/unit/test_orchestration.py` with in-process Dagster runs: retry with backoff, permanent
    failure, notification, resume, manual restart, precondition, backfill, shared run id.
- Local state in `data/_dagster` and `data/_orchestration` (git-ignored).
- Windows behaviour can only be checked on the project machine. The docker CLI from Python, UTF-8 output, alerts,
  logs and run ids were checked there (next section). Not checked: the process kill on timeout and the
  `docker rm -f` of a timed-out container (no step timed out).
- Not done:
  - schedules and sensors;
  - a production Dagster deployment (daemon as a service, Postgres storage);
  - per-step resource limits beyond one run at a time;
  - the Step Functions deployment.

## Validation on the project machine (2026-12-14)

Windows 11, PowerShell 5.1, host `.venv` Python 3.12, Docker Desktop. Code: HEAD `9ce1262` plus the TASK 03 changes,
not yet committed (package SHA-256 `272f795513a436f9` in the run manifests). Partition `mimic_iv_demo`. Injected
failure: Docker Desktop stopped (`docker desktop stop`). PostgreSQL alone cannot be stopped for this, because
`docker compose run` starts it again (`depends_on` in `docker/compose.yaml`).

Pipeline run `d84d6b84-5a0e-4d58-941e-87c531d38dd8`, one first run and four re-executions:
`docs/evidence/orchestration_failure_recovery.md` (generated from the Dagster run history and
`data/_orchestration/<run>/steps.jsonl`).

| Dagster run | What happened |
| --- | --- |
| `d84d6b84` | `landing` passed. `bronze` failed transient twice and waited 54 s before its second attempt. Before the third attempt an interrupt reached the process, most likely Ctrl+C in its console window (not confirmed). Dagster marked the run failed without running the failure hook, so no alert was sent |
| `f702647a` | Re-execution from the failure, Docker still stopped; `landing` not run again. `bronze`: 3 transient attempts, 59 s and 104 s between them (ranges 0–60 s and 60–120 s), then one alert (`attempts: 3`, `transient`) |
| `93ea2a36` | Docker Desktop started; re-execution from `bronze`. 14 nodes passed: `bronze` (already ingested), `silver`, `vocab_snapshot` (skipped, same release), `cdm_tables` and `constraints` (objects exist, skipped), `cdm_build`, `achilles`, `dqd`, `reconcile`, `dqd_report`, `services_up`. `webapi_source` failed permanent, no retry, one alert (finding 4) |
| `5eb4a2aa` | After the fix of finding 4: `webapi_source` failed permanent again, one alert (finding 5) |
| `39f1235b` | After the fix of finding 5: `webapi_source`, `cohort` and `rwe` passed. Run SUCCESS |

Run ids: the five Spark run manifests and every line of their JSON logs carry `pipeline_run_id` `d84d6b84-…`. The
alerts carry the pipeline and orchestrator run ids.

Evidence that the pipeline rewrote (11 files):
- every count is unchanged;
- every data fingerprint is unchanged except `cdm_source`, which holds the build date and commit;
- the reconciliation reports 3 rebuilds compared, 0 with different tables;
- only times, run ids, durations and code hashes changed.

Findings, each fixed and tested before the run went on:

| # | Finding | Fix |
| --- | --- | --- |
| 1 | The orchestrator stopped before any step: Windows Application Control blocked SQLAlchemy 2.1.10's compiled extensions, which Dagster's run storage imports | Environment only: the pure-Python wheel of the same SQLAlchemy version in the host `.venv`; Application Control left on (runbook troubleshooting) |
| 2 | With Docker Desktop stopped, this Docker version prints `failed to connect to the docker API`, which no transient pattern matched, so the first run (`dbcd0f0c`) failed permanent without retries (one alert) | Pattern added to the catalog; regression test with the observed message |
| 3 | An interrupt during a retry wait fails the run without an alert | Documented in the runbook; resume works as usual |
| 4 | `setup_webapi.py results` could not run twice: WebAPI 2.15's results DDL creates 14 indexes without `IF NOT EXISTS`. The DDL runs in one transaction, so nothing changed | `IF NOT EXISTS` added to each `CREATE INDEX` before the DDL runs; checked against the DDL served on the project machine (exactly those 14 lines change); unit test |
| 5 | `setup_webapi.py source` cannot run again once WebAPI has generated a cohort on the source: a foreign key from `webapi.generation_cache` stops the delete. One transaction again, nothing changed. The orchestrator had been told the opposite, by the script's own docstring | The registration (`roles results source`) is one-time setup, not a node; `webapi_source` runs `wait counts verify`; docstring corrected; guard test |

Findings 4 and 5 were in place before TASK 03, but its `restart: safe` declarations repeated the scripts' "can be
run again". A rebuild from scratch on another machine and the other three partitions were not run through the
orchestrator on this machine.
