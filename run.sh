#!/usr/bin/env bash
# run.sh — Khởi chạy project_test trên cụm Spark (YARN mode) qua Docker
# Đặt file này tại: spark/99-project/project_test/run.sh

set -euo pipefail

docker container stop project-spark 2>/dev/null || true
docker container rm  project-spark 2>/dev/null || true

docker run --rm -ti --name project-spark \
  --network=streaming-network \
  -v "$(cd "$(dirname "$0")/../../../.." && pwd)":/spark \
  -v spark_lib:/home/spark/.ivy2 \
  -v spark_data:/data \
  -e HADOOP_CONF_DIR=/spark/hadoop-conf/ \
  -e PYSPARK_DRIVER_PYTHON='python' \
  -e PYSPARK_PYTHON='./environment/bin/python' \
  -e KAFKA_BOOTSTRAP_SERVERS='localhost:9094,localhost:9194,localhost:9294' \
  -e KAFKA_SECURITY_PROTOCOL='SASL_PLAINTEXT' \
  -e KAFKA_SASL_MECHANISM='PLAIN' \
  -e KAFKA_SASL_JAAS_CONFIG='org.apache.kafka.common.security.plain.PlainLoginModule required username="username" password="password";' \
  -e KAFKA_SUBSCRIBE='product_view' \
  -e POSTGRES_URL='jdbc:postgresql://postgres:5432/product_analytics' \
  -e POSTGRES_USER='postgres' \
  -e POSTGRES_PASSWORD='UnigapPostgres@123' \
  unigap/spark:3.5 bash -c "
    cd /spark/99-project/project_test &&
    zip -r /tmp/browser.zip browser/ &&
    conda env create --file environment.yml --force &&
    source ~/miniconda3/bin/activate &&
    conda activate pyspark_conda_env &&
    conda pack -f -o pyspark_conda_env.tar.gz &&
    spark-submit \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3 \
      --conf spark.yarn.dist.archives=pyspark_conda_env.tar.gz#environment \
      --py-files /tmp/browser.zip \
      --deploy-mode client \
      --master yarn \
      /spark/99-project/project_test/main.py
  "
