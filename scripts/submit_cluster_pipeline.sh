#!/usr/bin/env bash
set -euo pipefail

echo "Running IT3150 Project 1 Pipeline against Spark Standalone Cluster (spark://spark-master:7077)..."
docker compose -f docker/docker-compose.yml exec -T spark-master \
  /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --jars /opt/spark/jars/graphframes-0.8.3-spark3.5-s_2.12.jar \
  /opt/spark-apps/scripts/run_pipeline.py --env cluster "$@"
