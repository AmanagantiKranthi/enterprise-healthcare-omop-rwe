# Local Spark runtime pinned to the AWS Glue 5.1 versions:
#   Python 3.11, Spark 3.5 (PySpark 3.5.8; Glue 5.1 runs 3.5.6, see ADR-003), Java 17 (Glue 5.1 release notes).
# Nothing Spark-related is installed on the Windows host.
#
# Build (repository root):
#   docker compose -f docker/compose.yaml --profile spark build spark

# Stage 1: Eclipse Temurin 17 runtime, copied into the Python image below.
FROM eclipse-temurin:17-jre@sha256:d5ba8a33c5ed157816c148ec3010926438430d197cd435324c9ef17fd86df75f AS jre

# Stage 2: Debian 12 Python 3.11 base.
FROM python:3.11-slim-bookworm@sha256:ef56ae98435cc40d8a27020b0b32a9941515acd5840f0fba34858bb34dd362d1

ENV JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/java/openjdk/bin:$PATH \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYSPARK_PYTHON=python3.11 \
    PYSPARK_DRIVER_PYTHON=python3.11

COPY --from=jre /opt/java/openjdk /opt/java/openjdk

# procps provides `ps`, which Spark's launcher scripts call.
RUN apt-get update \
    && apt-get install -y --no-install-recommends procps \
    && rm -rf /var/lib/apt/lists/*

COPY docker/spark/requirements-spark.txt /tmp/requirements-spark.txt
RUN pip install --no-cache-dir -r /tmp/requirements-spark.txt

# Create the jar folder first with mode 755: when ADD --chmod creates a missing parent folder,
# BuildKit gives the folder the same 644 mode, which a non-root user cannot enter (found 2026-12-02).
RUN mkdir -p -m 755 /opt/spark-jars

# PostgreSQL JDBC driver (pgJDBC 42.7.10, BSD-2-Clause) for Spark -> PostgreSQL loads.
# Pinned by SHA-256: the build stops if the downloaded bytes differ. SHA-1 of the same bytes is
# 35100a3f0899551e27af8fed4a3414619a4663b3, for comparison with the .sha1 Maven Central publishes for
# org.postgresql:postgresql:42.7.10.
ADD --checksum=sha256:cab1cd67cfa25c25de4348e532298028288a877ba01c77d1619fe45416193387 --chmod=644 \
    https://github.com/pgjdbc/pgjdbc/releases/download/REL42.7.10/postgresql-42.7.10.jar \
    /opt/spark-jars/postgresql-42.7.10.jar
ENV OMOP_JDBC_JAR=/opt/spark-jars/postgresql-42.7.10.jar

# Delta Lake 3.3.2 (Apache-2.0) for the incremental Silver tables (ADR-011): delta-spark_2.12 and the delta-storage
# jar it needs. Pinned by SHA-256; SHA-1 of the same bytes, for comparison with the .sha1 files Maven Central
# publishes for io.delta 3.3.2: delta-spark_2.12 07fff11b74e7284eec27fe106f31c95b3acc8018,
# delta-storage e24b01486ee7a26df8a2735eb186f4ee1821fc9e.
ADD --checksum=sha256:4e92085d5d794cf949c50bb665b91384857cad58680c2d0bfc9c7ad353e98e85 --chmod=644 \
    https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.3.2/delta-spark_2.12-3.3.2.jar \
    /opt/spark-jars/delta-spark_2.12-3.3.2.jar
ADD --checksum=sha256:c096975a2ca97ccc9b4005aa5cce16c9ac3903139d340da6665b66ace67d7c36 --chmod=644 \
    https://repo1.maven.org/maven2/io/delta/delta-storage/3.3.2/delta-storage-3.3.2.jar \
    /opt/spark-jars/delta-storage-3.3.2.jar
ENV OMOP_DELTA_JARS=/opt/spark-jars/delta-spark_2.12-3.3.2.jar,/opt/spark-jars/delta-storage-3.3.2.jar

# Run as a non-root user.
RUN useradd --create-home --uid 1000 spark
USER spark
WORKDIR /workspace

CMD ["python3.11", "--version"]
