# Runbook: CI checks and how to run each one locally

The workflow `.github/workflows/ci.yml` runs four independent jobs on every push to `main` and every pull request.
Any failing step fails the workflow. Each check below has a local command that runs the same tool, version and
settings (Windows PowerShell, repository root, Docker Desktop running).

| CI job | Check | Settings | Fails when |
| --- | --- | --- | --- |
| `lint-type-audit` | ruff | `pyproject.toml` `[tool.ruff]` | any finding |
| `lint-type-audit` | mypy 2.4.1 | `pyproject.toml` `[tool.mypy]` (default rules, not `--strict`) | any error outside the baseline list |
| `lint-type-audit` | pip-audit 2.10.1 on the three requirement files | no ignored advisory (see below) | any known vulnerability |
| `lint-type-audit`, `tests` | `pip install --no-deps -e .` and `pip check` | `pyproject.toml` `[build-system]`, `[project]` | the package does not build or a declared dependency is missing |
| `tests` | all tests in `tests/unit`, including the 2 PostgreSQL integration tests, on a PostgreSQL 16 service, and the 12 Delta Lake tests (incremental Silver and its demonstration, ADR-011) with the Delta Lake 3.3.2 jars, downloaded and checked against the SHA-256 of `docker/spark/Dockerfile` | `OMOP_TEST_PG=1`, marker `postgres`; `OMOP_DELTA_JARS`, marker `delta` | any test fails; a `postgres` test without `OMOP_TEST_PG=1`, or a `delta` test without `OMOP_DELTA_JARS`, is an error in CI (`tests/conftest.py`) |
| `tests` | line coverage | `[tool.coverage.run]`; two floors | package below 93%, scripts below 22% |
| `terraform` | `terraform fmt -check`, `terraform validate` (Terraform 1.17.2) | no backend, no AWS credentials, providers from `.terraform.lock.hcl` | formatting differs or the configuration is invalid |
| `docker` | Spark image build (pgJDBC and Delta Lake jars pinned by SHA-256; up to 3 attempts in CI, because Maven Central has answered runners with other content than the jar), version checks, spec tests and mypy inside the image; HADES Dockerfile build checks | `docker/spark/Dockerfile`, `docker/hades/Dockerfile` | the build or a check fails |

## Gates and why they have these values

| Gate | Value | Basis |
| --- | --- | --- |
| Coverage, `src/omop_lakehouse` | at least 93% | measured 93.16% (4,003 of 4,297 statements), 2026-12-15 on commit `4d3838b` (PR #4: the Silver snapshot and incremental Delta Lake commits merged with `main`), all 323 tests including PostgreSQL and Delta Lake; floor = the measured value rounded down. Since then: 93.33% (4,355 of 4,666), 2026-12-15, TASK 04 checkpoint 3 (incremental demonstration), all 329 tests, in the Linux sandbox and in CI on PR #8 (`db1df91`); floor kept. Earlier: 93.02% (3,571 of 3,839), 2026-12-15 on `af19606` (PR #3: end-to-end tests of the golden test and the claims build `main()`), 292 tests, floor raised to 93%; 88.63% (2,923 of 3,298), 2026-12-13 on `4e33673`, 257 tests, floor 88%; 90.08% (3,458 of 3,839) with the orchestration package (ADR-010), 2026-12-14, floor not raised |
| Coverage, `scripts/` | at least 22% | measured 22.34% (957 of 4,284 statements; 21 of 34 scripts have no test), same run. 2026-12-14 with the orchestration changes (ADR-010): 22.38% (959 of 4,286) |
| mypy baseline | 12 modules listed in `pyproject.toml` | 39 errors in these modules when mypy was added (23 are `DataFrame.first()` typed `Row \| None`); none is a known bug. `ignore_errors` suppresses their errors completely: they are not reported, and a new error in one of these modules goes undetected until the module leaves the list. Every other module, and every new one, must pass |
| pip-audit ignore | None | Until 2026-12-15 `PYSEC-2026-3966` (CVE-2026-32773, Spark History Server XSS) was ignored to keep pyspark at Glue 5.1's 3.5.6; the image now uses pyspark 3.5.8, which fixes it (ADR-003, update 2026-12-15) |

Rules for changing a gate: raise a coverage floor only from a measured run; remove a module from the mypy baseline in
the change that fixes its errors; never add a pip-audit ignore without the advisory, the reason it does not apply and
a review trigger in this table. The two coverage floors are separate so that the scripts' lower number cannot hide a
regression in the package.

Line coverage counts code run in the driver process. Code run inside Spark's Python workers (one `rdd.map` lambda
in `omop/transforms.py`) is not traced.

## One-time local setup

1. Rebuild the Spark image (it now also contains pytest-cov, mypy and types-PyYAML, pinned in
   `docker/spark/requirements-spark.txt`, and the Delta Lake 3.3.2 jars, downloaded from Maven Central during the
   build and checked against their SHA-256; the image sets `OMOP_DELTA_JARS`):

   ```powershell
   docker compose -f docker/compose.yaml --profile spark build spark
   ```

2. Create a throwaway database for the PostgreSQL tests inside the local server, so they never touch the project
   schemas (the tests create and drop their own uniquely named schemas):

   ```powershell
   docker exec omop-postgres sh -c 'createdb -U "$POSTGRES_USER" omop_test'
   ```

3. Install the host tools (ruff, pip-audit) into the host `.venv`:

   ```powershell
   .\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
   ```

## Local commands

Lint (host `.venv`):

```powershell
.\.venv\Scripts\python.exe -m ruff check scripts src tests
```

Package install (CI installs the package; the container normally runs from the source tree with
`PYTHONPATH=/workspace/src`, so this only checks that the package builds and its declared dependencies are met):

```powershell
docker compose -f docker/compose.yaml --profile spark run --rm spark sh -c "python3.11 -m pip install --user --no-deps -q -e . && python3.11 -m pip check"
```

Type check (Spark container: Python 3.11 with PySpark's type hints, as in CI):

```powershell
docker compose -f docker/compose.yaml --profile spark run --rm spark python3.11 -m mypy
```

Dependency audit (host `.venv`; pip-audit resolves the pinned files itself):

```powershell
.\.venv\Scripts\python.exe -m pip_audit --progress-spinner off -r requirements.txt -r requirements-dev.txt -r docker/spark/requirements-spark.txt
```

All tests with the PostgreSQL integration tests, then the two coverage gates (Spark container, database `omop_test`;
about 15 minutes):

```powershell
docker compose -f docker/compose.yaml --profile spark run --rm -e OMOP_TEST_PG=1 -e POSTGRES_DB=omop_test spark sh -c "python3.11 -m pytest -q tests/unit --cov --cov-report= && python3.11 -m coverage report --include='src/omop_lakehouse/*' --precision=2 --fail-under=93 && python3.11 -m coverage report --include='scripts/*' --precision=2 --fail-under=22 --format=total"
```

Expected: 329 passed, 0 skipped, and both gates pass. The image includes duckdb and dagster (pinned as in
`requirements.txt`; rebuild the image after a change of `docker/spark/requirements-spark.txt`) so that the two
`validate_sources` tests and the orchestration tests run as in CI; without them the scripts coverage falls to about 20.4%, below
its floor. Without `OMOP_TEST_PG=1` the two `postgres` tests are skipped locally (and the package coverage is lower
than the gate, because the database code paths do not run). The image sets `OMOP_DELTA_JARS`; in an image built before
the Delta Lake jars were added (`7a5ee8a`), or in the host `.venv`, the 12 `delta` tests are skipped.

Terraform (Terraform 1.17.2 on the host; `-backend=false` uses no state and no AWS credentials, and keeps an existing
backend initialisation untouched):

```powershell
terraform fmt -check -recursive -diff infra/terraform
terraform -chdir=infra/terraform/envs/dev init -backend=false -lockfile=readonly -input=false
terraform -chdir=infra/terraform/envs/dev validate
```

Docker images:

```powershell
docker build -f docker/spark/Dockerfile -t omop-spark:ci .
docker run --rm omop-spark:ci python3.11 -c "import sys, pyspark; print(sys.version.split()[0], pyspark.__version__)"
docker build --check docker/hades
```
