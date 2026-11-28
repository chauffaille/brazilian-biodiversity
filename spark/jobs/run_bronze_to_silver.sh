#!/usr/bin/env bash
# Runs the Bronze -> Silver Spark job from the Airflow image (client mode, driver in this container).
# MinIO credentials reach the executors through the spark-worker container env (compose),
# never through spark-submit arguments.
# Extra arguments are passed to the job, e.g. --batch-size 120 --include-loaded
set -euo pipefail
SRC=/opt/airflow/src
ZIP=$(mktemp -d)/bbi_src.zip
python -c "import shutil,sys; shutil.make_archive(sys.argv[1][:-4], 'zip', sys.argv[2])" "$ZIP" "$SRC"
exec spark-submit \
  --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" \
  --name bbi_bronze_to_silver \
  --jars /opt/jars/postgresql.jar \
  --py-files "$ZIP" \
  --driver-memory "${SPARK_DRIVER_MEMORY:-512m}" \
  --executor-memory "${SILVER_EXECUTOR_MEMORY:-512m}" \
  --conf spark.executor.cores="${SILVER_EXECUTOR_CORES:-1}" \
  --conf spark.cores.max="${SILVER_EXECUTOR_CORES:-1}" \
  --conf spark.driver.host=airflow-scheduler \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.sql.session.timeZone=UTC \
  --conf spark.driver.extraJavaOptions=-Duser.timezone=UTC \
  --conf spark.executor.extraJavaOptions=-Duser.timezone=UTC \
  --conf spark.sql.shuffle.partitions="${SILVER_SHUFFLE_PARTITIONS:-4}" \
  --conf spark.default.parallelism=4 \
  --conf spark.sql.adaptive.enabled=true \
  --conf spark.sql.ansi.enabled=false \
  --conf spark.rdd.compress=true \
  --conf spark.python.worker.reuse=true \
  --conf spark.ui.enabled=false \
  /opt/airflow/spark/jobs/bronze_to_silver.py "$@"
