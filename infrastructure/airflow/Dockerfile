# Airflow image for Brazilian Biodiversity Intelligence
#  - official apache/airflow base (LocalExecutor, FAB auth)
#  - Java 17 + full PySpark distribution -> spark-submit to the standalone cluster (client mode)
#  - dbt Core + dbt-postgres in an isolated venv (/opt/dbt-venv) to avoid dependency clashes
ARG AIRFLOW_BASE_IMAGE=apache/airflow:3.3.2-python3.12
FROM ${AIRFLOW_BASE_IMAGE}

ARG AIRFLOW_VERSION=3.3.2
ARG PYTHON_VERSION=3.12
ARG SPARK_VERSION=4.1.4
ARG DBT_CORE_VERSION=1.12.7
ARG DBT_POSTGRES_VERSION=1.11.0

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && apt-get clean && rm -rf /var/lib/apt/lists/* \
 && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /usr/lib/jvm/java-17 \
 && python -m venv /opt/dbt-venv \
 && chown -R airflow:0 /opt/dbt-venv
ENV JAVA_HOME=/usr/lib/jvm/java-17

USER airflow
COPY --chown=airflow:0 requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir \
      "apache-airflow==${AIRFLOW_VERSION}" \
      -r /tmp/requirements.txt \
      "pyspark==${SPARK_VERSION}" \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt" \
 && /opt/dbt-venv/bin/pip install --no-cache-dir \
      "dbt-core==${DBT_CORE_VERSION}" "dbt-postgres==${DBT_POSTGRES_VERSION}"

# Great Expectations (GX Core) in its own venv: its dependencies (pandas, scipy, altair, ...)
# are kept out of Airflow's constrained environment. Called as $GX_PYTHON.
ARG GX_VERSION=1.25.0
USER root
RUN python -m venv /opt/gx-venv && chown -R airflow:0 /opt/gx-venv
USER airflow
RUN /opt/gx-venv/bin/pip install --no-cache-dir "great_expectations[postgresql]==${GX_VERSION}" \
 && /opt/gx-venv/bin/pip freeze | grep -iE "^(great.expectations|sqlalchemy|psycopg2|pandas)="

# PostgreSQL JDBC driver for Spark staging writes (shipped to executors with --jars)
ARG PG_JDBC_VERSION=42.7.15
ARG PG_JDBC_SHA1=b914f940d45e3a661e9faab38b0091f432b65c27
USER root
RUN mkdir -p /opt/jars \
 && curl -fsSL -o /opt/jars/postgresql-${PG_JDBC_VERSION}.jar \
      "https://repo1.maven.org/maven2/org/postgresql/postgresql/${PG_JDBC_VERSION}/postgresql-${PG_JDBC_VERSION}.jar" \
 && echo "${PG_JDBC_SHA1}  /opt/jars/postgresql-${PG_JDBC_VERSION}.jar" | sha1sum -c - \
 && ln -s /opt/jars/postgresql-${PG_JDBC_VERSION}.jar /opt/jars/postgresql.jar
USER airflow

ENV SPARK_HOME=/home/airflow/.local/lib/python${PYTHON_VERSION}/site-packages/pyspark \
    PYSPARK_PYTHON=python3 \
    DBT_BIN=/opt/dbt-venv/bin/dbt \
    GX_PYTHON=/opt/gx-venv/bin/python
