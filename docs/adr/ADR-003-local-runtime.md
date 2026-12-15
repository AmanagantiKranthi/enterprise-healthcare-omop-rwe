# ADR-003: Local runtime pinned for AWS Glue parity

- Status: Accepted (2026-12-02); AWS target confirmed by ADR-008 AW-9 (2026-12-05): Glue 5.1; PySpark patch update 2026-12-15 (below)
- Deciders: project owner

## Context

- The machine's default `python` is 3.15.0; Python 3.12.10 is also installed.
- Only JDK 21 is installed; Spark 3.5 supports Java 8, 11 and 17.
- AWS Glue 5.1 documentation lists Python 3.11, Spark 3.5.6 and Java 17.
- PySpark 3.5.6 package classifiers list Python up to 3.11.
- Native Spark on Windows needs extra Hadoop binaries (winutils.exe, hadoop.dll).

Options considered: (1) slim project Docker image, (2) official AWS Glue 5.0 image
`public.ecr.aws/glue/aws-glue-libs:5`, (3) native PySpark on Windows.

## Decision

- **Spark runs in a slim project image** `omop-spark:3.5.6-py3.11` (`docker/spark/Dockerfile`):
  Python 3.11 + Eclipse Temurin 17 JRE + PySpark 3.5.6, matching Glue 5.1. Nothing Spark-related is
  installed on Windows; the machine's JDK 21 and `JAVA_HOME` stay unchanged.
- **Host tooling** (downloads, validation, small utilities) runs in `.venv` on Python 3.12.10,
  created with `py -3.12 -m venv .venv`. All code stays 3.11-compatible
  (`requires-python >=3.11,<3.13`, ruff `target-version = py311`).
- The official Glue 5.0 image may be used later as a cross-check; it is not the default.
- No runtime upgrade without a recorded test.

## Evidence

- Smoke test `scripts/spark_smoke_test.py` passed 5/5 checks on Python 3.11 + Spark 3.5.6 +
  Java 17.0.13 in a cloud workspace (2026-12-02), before the image was built locally.
- Local container `omop-spark:3.5.6-py3.11` on the project machine (2026-12-02): smoke test
  PASS 5/5 — Python 3.11, Spark 3.5.6, Java 17.0.21.1, Parquet round-trip on the Windows bind mount,
  and `patients.csv.gz` read with 100 rows / 100 distinct `subject_id`.

## Follow-up

- Base images use floating tags (`eclipse-temurin:17-jre`, `python:3.11-slim-bookworm`); the Java
  patch level already differs between the cloud test (17.0.13) and the local build (17.0.21.1).
  Pin both by digest before Week 3 ETL work so every build is reproducible.

## Open item (closed 2026-12-05)

ADR-008 AW-9 (2026-12-05) compared Glue 5.1 and Glue 6.0/6.1: Glue 5.1 is the AWS target (same versions as this image); Glue 6.x is a follow-up that needs a Spark 4.1 image and the golden tests.

## Update 2026-12-03: PostgreSQL JDBC driver and Spark-to-PostgreSQL access

- The image now contains pgJDBC 42.7.10 at `/opt/spark-jars/postgresql-42.7.10.jar`, downloaded from the
  pgJDBC GitHub release and pinned with
  `ADD --checksum=sha256:cab1cd67cfa25c25de4348e532298028288a877ba01c77d1619fe45416193387`.
- Second source: the SHA-1 of the pinned bytes, `35100a3f0899551e27af8fed4a3414619a4663b3`, equals the
  `.sha1` file Maven Central publishes for `org.postgresql:postgresql:42.7.10` (checked on the project
  machine on 2026-12-02).
- Build finding: `ADD --chmod=644` created the missing `/opt/spark-jars` folder with mode 644, so the
  non-root `spark` user could not read the jar. The folder is now created with mode 755 first.
- Compose `spark` service: credentials from `../.env`, PostgreSQL at `omop-postgres:5432` on the compose
  network, `TZ=UTC`, and it waits for PostgreSQL to be healthy.
- Smoke test after the change: PASS 5/5 (Python 3.11, Spark 3.5.6, Java 17.0.21.1).

## Update 2026-12-03: images pinned by digest (Week 2 Task 6)

The follow-up above is closed. `scripts/image_pins.py pin` rewrote every pulled image reference as `tag@digest`:

| Reference | Where | Digest source |
| --- | --- | --- |
| `postgres:16@sha256:dd2bf3ce2dc83a81674cf7f217fcfd8a5009a4b325dda5b843bfee82a06cff6f` | `docker/compose.yaml` | The image on the project machine, i.e. the server (PostgreSQL 16.16) behind all Week 2 evidence |
| `eclipse-temurin:17-jre@sha256:d5ba8a33c5ed157816c148ec3010926438430d197cd435324c9ef17fd86df75f` | `docker/spark/Dockerfile` | Docker Hub on 2026-12-03 |
| `python:3.11-slim-bookworm@sha256:ef56ae98435cc40d8a27020b0b32a9941515acd5840f0fba34858bb34dd362d1` | `docker/spark/Dockerfile` | Docker Hub on 2026-12-03 |

- The two base images are not in the local image list (BuildKit keeps build bases in its cache), so the script
  resolved them from the registry: they are the current tags on 2026-12-03, not necessarily the bases of the
  2026-12-02 build. The Spark image was rebuilt from the pins and the smoke test re-run: PASS 5/5 with Python
  3.11.18, Spark 3.5.6 and Java 17.0.21.1, the same versions the Task 3 reference load recorded
  (`docs/evidence/spark_smoke_test.md`, which the smoke test now writes).
- `omop-postgres` was recreated from the pinned reference (data in the `omop_pgdata` volume); the schema inventory
  afterwards matched the earlier counts.
- `scripts/image_pins.py check` is the gate: every pulled reference pinned, service images present locally, running
  containers on exactly the pinned image (`docs/evidence/image_pins.md`).

Updating a pin: set the reference back to its tag, `docker pull` it, run `image_pins.py pin`, rebuild, run the smoke
test and `image_pins.py check`, and commit the new digest with the evidence.

## Update 2026-12-03: OHDSI R tools (Week 3 Task 6)

Achilles and DataQualityDashboard run in a third image, `omop-hades:1.19.0-dqd2.9.1` (`docker/hades/Dockerfile`,
compose service `hades`, profile `hades`, used headless with `Rscript`):

| Item | Value | Why |
| --- | --- | --- |
| Base | `ohdsi/broadsea-hades:1.19.0@sha256:95ade14db0acc2dd25d46e82b937399598b547fcec109e7255b61ab6ecf6868e` | Official OHDSI image built from the HADES-wide release 2025Q3 lockfile (R 4.4.1, DatabaseConnector 7.0.0, Achilles 1.7.2). Newest tag on Docker Hub on 2026-12-03 (`latest` had the same digest); `1.23.0` (2026Q3) was not published |
| Change | DataQualityDashboard 2.8.0 → 2.9.1 from the `v2.9.1` tag commit `321dc449`, `dependencies = FALSE` | 2.8.1 fixed errors with vocabulary tables outside the CDM schema (this project uses `vocab`); 2.9.1 is the release whose thresholds the Week 2 gate uses. All its dependencies are in the base image; nothing else changes |
| Check | The build stops unless DQD is 2.9.1 from that commit; every R script stops unless DatabaseConnector 7.0.0, Achilles 1.7.2 and DQD 2.9.1 are loaded (`ohdsi/common.R`) | The runtime of the evidence is the runtime in the repository |

`scripts/image_pins.py check` lists the new base under `FROM` (pinned) and the built image under `INFO`.

## Update 2026-12-15: PySpark 3.5.8 in the image (security patch)

| Item | Value |
| --- | --- |
| Change | `docker/spark/requirements-spark.txt`: `pyspark` 3.5.6 → 3.5.8; image tag `omop-spark:3.5.8-py3.11`; CI image check and `scripts/spark_smoke_test.py` expect 3.5.8 |
| Why | Dependabot alert GHSA-9437-39hj-3c93 / PYSEC-2026-3966 (CVE-2026-32773, medium): stored cross-site scripting in the Spark History Server, fixed in 3.5.8. Until now it was ignored in `pip-audit` because the project never runs the History Server and sets `spark.ui.enabled=false`; patching removes the ignore entirely |
| Parity with Glue | AWS Glue 5.1 runs Spark 3.5.6. The image is now one patch release ahead on the same 3.5 line (Scala 2.12, Python 3.11, Java 17 unchanged). Patch releases carry fixes only; one listed in the Dependabot PR can change results: SPARK-54750, `ROUND` returned NULL for some Decimal values and now returns the rounded value |
| Recorded test | CI on the Dependabot branch (run 13, 2026-12-14) installed pyspark 3.5.8 and passed all 287 unit and PostgreSQL integration tests, including the golden and reconciliation tests; `pip-audit` found no known vulnerabilities. The only failure was the image check that pinned 3.5.6, which this change updates |
| Project machine (2026-12-15) | Image `omop-spark:3.5.8-py3.11` rebuilt (with the Delta Lake jars of ADR-011); `scripts/spark_smoke_test.py` PASS 5/5 (Python 3.11, Spark 3.5.8, Java 17.0.21.1); `scripts/image_pins.py check` gate PASS. Evidence: `docs/evidence/spark_smoke_test.md`, `docs/evidence/image_pins.md` (commit `639f096`). Earlier evidence files record the 3.5.6 runs and stay as they are |
| Revisit | When the AWS target moves off Glue 5.1 (ADR-008 AW-9); if Glue 5.1 ever adopts a 3.5 release above 3.5.8, follow it |
