# Local Spark runtime pinned to the AWS Glue 5.1 versions:
#   Python 3.11, Spark 3.5.6, Java 17 (Glue 5.1 release notes).
# Nothing Spark-related is installed on the Windows host.
#
# Build (repository root):
#   docker compose -f docker/compose.yaml --profile spark build spark

# Stage 1: Eclipse Temurin 17 runtime, copied into the Python image below.
FROM eclipse-temurin:17-jre AS jre

# Stage 2: Debian 12 Python 3.11 base.
FROM python:3.11-slim-bookworm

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

# Run as a non-root user.
RUN useradd --create-home --uid 1000 spark
USER spark
WORKDIR /workspace

CMD ["python3.11", "--version"]
