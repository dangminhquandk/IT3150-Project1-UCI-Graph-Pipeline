"""Các fixture PyTest dùng chung cho PySpark, Lakehouse tạm, SQLite DB tạm và GraphFrames."""

from __future__ import annotations

import os
import shutil
import tempfile
from collections.abc import Generator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from src.config import DatabaseConfig, LakehouseConfig
from src.serving.db_client import ServingDatabaseClient
from src.utils.spark_session import get_spark_session


@pytest.fixture(scope="session")
def spark_session() -> Generator[SparkSession, None, None]:
    """Khởi tạo một SparkSession cục bộ kèm GraphFrames 0.8.3 dùng chung cho cả bộ test."""
    checkpoint_dir = tempfile.mkdtemp(prefix="spark_test_checkpoint_")

    spark = get_spark_session(
        app_name="PyTest_UCIRetailGraphPipeline",
        env="local",
        master_url="local[2]",
        extra_configs={
            "spark.sql.shuffle.partitions": "2",
            "spark.ui.enabled": "false",
            "spark.sparkContext.checkpointDir": checkpoint_dir,
        },
    )

    yield spark

    spark.stop()
    if os.path.exists(checkpoint_dir):
        shutil.rmtree(checkpoint_dir, ignore_errors=True)


@pytest.fixture()
def temp_lakehouse(tmp_path: Path) -> LakehouseConfig:
    """Cây thư mục Lakehouse tạm thời (tách biệt hoàn toàn khỏi thư mục data/ thật)."""
    return LakehouseConfig(data_root=tmp_path)


@pytest.fixture()
def temp_db_client(tmp_path: Path) -> ServingDatabaseClient:
    """SQLite ServingDatabaseClient tạm thời để kiểm thử đơn vị và tích hợp."""
    db_cfg = DatabaseConfig(sqlite_path=tmp_path / "test_serving.db")
    return ServingDatabaseClient(config=db_cfg)
