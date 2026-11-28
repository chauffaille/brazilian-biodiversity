# Spark standalone (master / worker) image.
# Built from python:3.12-slim-bookworm + the PySpark distribution so that executors run the
# SAME Python minor (3.12) and Spark version as the driver inside the Airflow image.
# (apache/spark images ship Python 3.10; Bitnami Spark images are no longer published.)
ARG SPARK_BASE_IMAGE=python:3.12-slim-bookworm
FROM ${SPARK_BASE_IMAGE}

ARG SPARK_VERSION=4.1.4

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps tini \
 && apt-get clean && rm -rf /var/lib/apt/lists/* \
 && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /usr/lib/jvm/java-17 \
 && pip install --no-cache-dir "pyspark==${SPARK_VERSION}" \
 && useradd --create-home --uid 185 spark \
 && mkdir -p /opt/spark/work /opt/spark/logs && chown -R spark /opt/spark

# executors read Bronze objects from MinIO themselves (same boto3 as the Airflow constraints)
ARG BOTO3_VERSION=1.43.75
RUN pip install --no-cache-dir "boto3==${BOTO3_VERSION}"

ENV JAVA_HOME=/usr/lib/jvm/java-17 \
    SPARK_HOME=/usr/local/lib/python3.12/site-packages/pyspark \
    SPARK_WORKER_DIR=/opt/spark/work \
    SPARK_LOG_DIR=/opt/spark/logs \
    PYSPARK_PYTHON=python3 \
    SPARK_NO_DAEMONIZE=true
ENV PATH="${SPARK_HOME}/bin:${PATH}"

USER spark
WORKDIR /opt/spark
ENTRYPOINT ["/usr/bin/tini", "--"]
