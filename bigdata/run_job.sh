#!/usr/bin/env bash
# Lance un script PySpark dans le conteneur "spark".
#   ./run_job.sh                    -> streaming_job.py (pipeline temps réel)
#   ./run_job.sh analyse_batch.py   -> analyses de lot sur Cassandra
# Le 1er lancement télécharge les connecteurs (accès Internet requis, ~1-2 min).
set -euo pipefail
cd "$(dirname "$0")"
SCRIPT="${1:-streaming_job.py}"

PACKAGES="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
PACKAGES+=",com.datastax.spark:spark-cassandra-connector_2.12:3.5.1"
PACKAGES+=",org.elasticsearch:elasticsearch-spark-30_2.12:8.15.3"

docker compose exec -T spark /opt/spark/bin/spark-submit \
  --master "local[*]" \
  --driver-memory 1g \
  --packages "$PACKAGES" \
  --conf spark.jars.ivy=/root/.ivy2 \
  --conf spark.cassandra.connection.host=cassandra \
  --conf spark.sql.shuffle.partitions=4 \
  "/opt/app/${SCRIPT}"
