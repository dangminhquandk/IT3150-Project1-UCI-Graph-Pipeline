#!/usr/bin/env bash
set -euo pipefail

# Gửi toàn bộ pipeline vào cụm Spark Standalone (1 Master + 2 Workers) đang chạy trong Docker.
# Có thể truyền thêm cờ cho run_pipeline.py qua "$@" (ví dụ: --skip-benchmark).
echo "Running IT3150 Project 1 Pipeline against Spark Standalone Cluster (spark://spark-master:7077)..."
docker compose -f docker/docker-compose.yml exec -T spark-master \
  /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --jars /opt/spark/jars/graphframes-0.8.3-spark3.5-s_2.12.jar \
  /opt/spark-apps/scripts/run_pipeline.py --env cluster "$@"
