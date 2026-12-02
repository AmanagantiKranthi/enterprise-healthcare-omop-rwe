# Local development environment

Inventory verified on 2026-12-02 with read-only PowerShell commands (Week 1, Steps 1–3).

| Component | Verified value | Project decision |
| --- | --- | --- |
| OS | Windows 11 Pro, build 26300, AMD64 | No change |
| Shell | Windows PowerShell 5.1.26100 (Desktop) | Commands written for 5.1: no `&&`; files created by Python/VS Code, never with `>` (UTF-16) |
| Python (PATH default) | 3.15.0 at `C:\Python315` | Not used by this project; PATH left unchanged |
| Python (project) | 3.12.10 via `py -3.12` | Project virtual environment `.venv` (verified 3.12.10) |
| Java | Temurin JDK 21.0.9; machine `JAVA_HOME` = JDK 21 | Kept for Synthea / WhiteRabbit / Usagi. Spark 3.5 supports Java 8/11/17 only, so a project-scoped JDK 17 will be added |
| PySpark / Spark | Not installed (no package in 3.12 or 3.15; no `SPARK_HOME`) | PySpark 3.5.x pinned in `.venv` (later step) |
| Docker | Engine 29.8.2, linux/amd64; Compose v5.5 | Used for PostgreSQL and Broadsea |
| WSL | 3.0.5.0, kernel 6.18; `docker-desktop` on WSL 2 | No change |
| Docker resources | 16 CPUs, 15.6 GiB memory; data on C: (30 GB used) | Stop unrelated stacks before running Broadsea |
| PostgreSQL | No Windows service; `psql` not on PATH; other projects' containers on ports 5432–5434 | New `omop-postgres` container (postgres:16) on port 5435 |
| Git | 2.56.0; `init.defaultbranch=main` | Line endings controlled by repo `.gitattributes` |
| Hardware | 31.9 GB RAM, 16 logical CPUs | — |
| Disk | D: 242.1 GB free of 244.1 GB; C: 271.9 GB free | — |
| Network | physionet.org, github.com, www.cms.gov reachable on 443 | — |
| Free ports | 80 and 5435 not listening | Reserved for Broadsea and `omop-postgres` |

Open risk to test: one vendor (Cloudera) lists Python 3.8–3.11 for Spark 3.5.x; this project
runs 3.12 locally. PySpark will be smoke-tested on 3.12 before any ETL depends on it, and the
Glue 5.1 vs 6.0 ADR will settle the AWS runtime.
