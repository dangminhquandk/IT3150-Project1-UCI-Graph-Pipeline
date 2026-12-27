"""Module khởi tạo và quản lý SparkSession chuẩn hóa cho môi trường Local & Cluster."""

from __future__ import annotations

import os
import sys
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import SparkSession

from src.utils.logger import get_logger

logger = get_logger("SparkSessionManager")


def _resolve_config_path(config_path: str | None = None) -> Path:
    """Xác định đường dẫn tuyệt đối của file cấu hình YAML."""
    if config_path:
        return Path(config_path).resolve()

    current_dir = Path(__file__).resolve().parent
    project_root = current_dir.parent.parent
    return project_root / "configs" / "app_config.yaml"


def load_app_config(config_path: str | None = None) -> dict[str, Any]:
    """Đọc cấu hình hệ thống từ YAML file với fallback an toàn."""
    target_path = _resolve_config_path(config_path)
    if target_path.exists():
        try:
            with open(target_path, encoding="utf-8") as f:
                return yaml.safe_load(f) or {}
        except Exception as e:
            logger.warning(
                f"Không thể đọc file config tại {target_path}: {e}. Dùng config mặc định."
            )
    return {}


def get_spark_session(
    app_name: str | None = None,
    env: str | None = None,
    master_url: str | None = None,
    extra_configs: dict[str, str] | None = None,
    config_path: str | None = None,
) -> SparkSession:
    """Khởi tạo hoặc tái sử dụng SparkSession chuẩn hóa với PySpark 3.5.3 + GraphFrames 0.8.3.

    Thiết kế:
    - Đồng bộ Python runtime giữa Driver & Worker (tránh PYTHON_VERSION_MISMATCH).
    - KryoSerializer giảm chi phí tuần tự hóa dữ liệu bảng & đồ thị khi shuffle.
    - Adaptive Query Execution (AQE) tự gộp các partition nhỏ sau bước shuffle.
    - Giữ đầy đủ cờ `--add-opens` tương thích OpenJDK 17/21.
    - Đăng ký checkpoint directory cục bộ phục vụ cắt ngắn lineage trong thuật toán lặp.
    """
    cfg = load_app_config(config_path)

    current_python = sys.executable
    os.environ.setdefault("PYSPARK_PYTHON", current_python)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", current_python)

    target_env = env or cfg.get("app", {}).get("environment", "local")
    spark_cfg = cfg.get("spark", {})
    env_cfg = spark_cfg.get(target_env, {})

    resolved_app_name = app_name or cfg.get("app", {}).get("name", "UCIRetailGraphLakehouse")
    resolved_master = master_url or env_cfg.get(
        "master", "local[*]" if target_env == "local" else "spark://spark-master:7077"
    )

    driver_memory = env_cfg.get("driver_memory", "4g")
    executor_memory = env_cfg.get("executor_memory", "4g")
    shuffle_partitions = str(env_cfg.get("shuffle_partitions", 8 if target_env == "local" else 16))
    checkpoint_dir = spark_cfg.get("checkpoint_dir", "/tmp/spark-checkpoints")

    logger.info(
        f"Khởi tạo SparkSession | App: '{resolved_app_name}' | Env: '{target_env}' | Master: '{resolved_master}'"
    )

    builder = SparkSession.builder.appName(resolved_app_name).master(resolved_master)

    java_reflection_opts = (
        "--add-opens=java.base/java.lang=ALL-UNNAMED "
        "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED "
        "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED "
        "--add-opens=java.base/java.io=ALL-UNNAMED "
        "--add-opens=java.base/java.net=ALL-UNNAMED "
        "--add-opens=java.base/java.nio=ALL-UNNAMED "
        "--add-opens=java.base/java.util=ALL-UNNAMED "
        "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED "
        "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED "
        "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED "
        "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED "
        "--add-opens=java.base/sun.security.action=ALL-UNNAMED "
        "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED "
        "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED"
    )

    base_spark_configs = {
        "spark.driver.memory": driver_memory,
        "spark.executor.memory": executor_memory,
        "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
        "spark.kryoserializer.buffer.max": "512m",
        "spark.driver.extraJavaOptions": java_reflection_opts,
        "spark.executor.extraJavaOptions": java_reflection_opts,
        "spark.sql.shuffle.partitions": shuffle_partitions,
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.parquet.compression.codec": "snappy",
        "spark.hadoop.parquet.block.size": str(128 * 1024 * 1024),
        "spark.hadoop.parquet.page.size": str(1 * 1024 * 1024),
        "spark.hadoop.parquet.enable.dictionary": "true",
        "spark.jars.packages": "graphframes:graphframes:0.8.3-spark3.5-s_2.12",
        "spark.jars.repositories": "https://repos.spark-packages.org/",
        "spark.ui.showConsoleProgress": "true",
    }

    for k, v in base_spark_configs.items():
        builder = builder.config(k, v)

    if extra_configs:
        for k, v in extra_configs.items():
            builder = builder.config(k, v)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    try:
        Path(checkpoint_dir).mkdir(parents=True, exist_ok=True)
        spark.sparkContext.setCheckpointDir(checkpoint_dir)
        logger.debug(f"Đã đăng ký Checkpoint Directory tại: {checkpoint_dir}")
    except Exception as e:
        logger.warning(f"Không thể tạo checkpoint directory {checkpoint_dir}: {e}")

    logger.info(f"SparkSession sẵn sàng: Spark version {spark.version}")
    return spark
