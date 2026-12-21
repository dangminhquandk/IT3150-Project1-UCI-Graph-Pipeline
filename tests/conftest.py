"""PyTest fixtures for PySpark, Lakehouse, Serving DB, and GraphFrames testing."""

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
    """Singleton local SparkSession with GraphFrames 0.8.3 for the test suite."""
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
    """Isolated temporary LakehouseConfig directory tree."""
    return LakehouseConfig(data_root=tmp_path)


@pytest.fixture()
def temp_db_client(tmp_path: Path) -> ServingDatabaseClient:
    """Isolated SQLite ServingDatabaseClient for unit/integration tests."""
    db_cfg = DatabaseConfig(sqlite_path=tmp_path / "test_serving.db")
    return ServingDatabaseClient(config=db_cfg)
