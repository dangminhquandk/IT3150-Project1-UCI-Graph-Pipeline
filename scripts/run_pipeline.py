"""Bộ điều phối chạy toàn trình 5 bước

Các bước thực thi theo đúng thứ tự:
1. Tải và đọc bộ dữ liệu thực tế UCI Online Retail II (1.067M+ dòng giao dịch + danh mục SKU).
2. Làm sạch dữ liệu Veracity 6 bước và xuất Lakehouse Parquet/Snappy 3 tầng.
3. Phân tích lô bằng thuần Spark SQL (Doanh thu tháng, Top 20 SP, Quốc gia, RFM NTILE(4)).
4. Dựng đồ thị đồng mua hàng + tự cài Weighted PageRank (đối chứng PySpark & CSR)
   + chạy GraphFrames 0.8.3 (PageRank thường, Label Propagation, gợi ý 2-Hop Motif).
5. Chạy 3 bài thực nghiệm benchmark (SQL Storage, Spark Tuning, Scaling 250K -> 3M).
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from src.analytics.graph_analytics import ProductGraphAnalyzer
from src.batch.batch_processor import BatchProcessor
from src.benchmark.pipeline_benchmark import PipelineBenchmarkRunner
from src.config import GRAPH_CONFIG, LAKEHOUSE_CONFIG
from src.ingestion.uci_loader import prepare_uci_raw_datasets
from src.pipeline.graph_builder import CoPurchaseGraphBuilder
from src.serving.db_client import ServingDatabaseClient
from src.storage.lakehouse_manager import LakehouseManager
from src.utils.logger import get_logger
from src.utils.spark_session import get_spark_session

logger = get_logger("RunPipeline")


def run_pipeline(
    env: str = "local",
    force: bool = False,
    skip_benchmark: bool = False,
) -> None:
    t0 = time.perf_counter()
    db_client = ServingDatabaseClient()
    db_client.reset_database()

    logger.info("IT3150 PROJECT 1 — UCI ONLINE RETAIL II LAKEHOUSE & GRAPH PIPELINE")
    logger.info("Environment: %s | Serving Backend: %s", env, db_client.backend_name)

    # Bước 1: Tải, đọc Excel và xuất CSV thô của bộ UCI Online Retail II
    logger.info("[1/5] Preparing UCI Online Retail II Raw Datasets...")
    tx_csv, prod_csv, raw_stats = prepare_uci_raw_datasets(
        config=LAKEHOUSE_CONFIG,
        force_regenerate=force,
    )
    logger.info(
        "Raw UCI Stats: %d rows | %d invoices | %d catalog SKUs",
        raw_stats["raw_rows"],
        raw_stats["unique_raw_invoices"],
        raw_stats["catalog_products"],
    )

    # Bước 2: Làm sạch Veracity 6 bước và ghi 2 tầng Parquet (Refined + Hive Partitioned)
    logger.info("[2/5] Running 3-Tier Parquet/Snappy Lakehouse ETL & Veracity Cleansing...")
    lh_mgr = LakehouseManager(LAKEHOUSE_CONFIG)
    _, quality_df, storage_comp_df = lh_mgr.transform_raw_to_refined_and_partitioned(
        raw_tx_csv_path=tx_csv,
        raw_prod_csv_path=prod_csv,
    )
    db_client.write_dataframe(quality_df, "data_quality_report", if_exists="replace")
    db_client.write_dataframe(storage_comp_df, "storage_comparison", if_exists="replace")

    spark = get_spark_session(app_name="IT3150-UCIRetail-GraphPipeline", env=env)
    try:
        # Bước 3: Phân tích lô thuần Spark SQL (Doanh thu, Top 20, Quốc gia, RFM NTILE(4))
        logger.info("[3/5] Executing Pure Spark SQL Batch Analytics & NTILE(4) RFM...")
        batch_proc = BatchProcessor(LAKEHOUSE_CONFIG, db_client)
        batch_proc.run_spark_batch_analytics(spark=spark, persist_to_db=True)

        # Bước 4: Dựng đồ thị đồng mua hàng + chạy Weighted PageRank & các thuật toán GraphFrames
        logger.info("[4/5] Building Co-Purchase Graph & Running Weighted PageRank / GraphFrames...")
        builder = CoPurchaseGraphBuilder(LAKEHOUSE_CONFIG, GRAPH_CONFIG)
        built_graphs = builder.build_from_parquet(
            spark=spark,
            num_partitions=8 if env == "local" else 16,
            cache_graphs=True,
            save_parquet=True,
        )
        analyzer = ProductGraphAnalyzer(GRAPH_CONFIG, db_client)
        analyzer.run_analytics(built_graphs, persist_to_db=True)

        built_graphs.vertices_df.unpersist(blocking=False)
        built_graphs.full_edges_df.unpersist(blocking=False)
        built_graphs.backbone_edges_df.unpersist(blocking=False)

        # Bước 5: Chạy 3 bài thực nghiệm định lượng (có thể bỏ qua bằng --skip-benchmark)
        if not skip_benchmark:
            logger.info("[5/5] Executing 3 Empirical Benchmarks (SQL Storage, Spark Tuning, Scaling 250K-3M)...")
            bench_runner = PipelineBenchmarkRunner(LAKEHOUSE_CONFIG, GRAPH_CONFIG, db_client)
            bench_runner.run_sql_storage_benchmark(persist_to_db=True)
            bench_runner.run_spark_tuning_benchmark(spark=spark, persist_to_db=True)
            bench_runner.run_scaling_curve_benchmark(spark=spark, persist_to_db=True)
        else:
            logger.info("[5/5] Skipping Benchmarks (--skip-benchmark enabled).")
    finally:
        spark.stop()

    elapsed = time.perf_counter() - t0
    logger.info("PIPELINE COMPLETED SUCCESSFULLY IN %.2f SECONDS", elapsed)
    logger.info("Launch Dashboard: .venv/bin/uvicorn src.dashboard.api:app --host 127.0.0.1 --port 8000")


def main() -> None:
    parser = argparse.ArgumentParser(description="Run IT3150 Project 1 End-to-End Pipeline")
    parser.add_argument("--env", choices=["local", "cluster"], default="local")
    parser.add_argument("--force", action="store_true", help="Force re-download and re-export UCI CSV")
    parser.add_argument("--skip-benchmark", action="store_true", help="Skip benchmark suite")
    args = parser.parse_args()

    run_pipeline(
        env=args.env,
        force=args.force,
        skip_benchmark=args.skip_benchmark,
    )


if __name__ == "__main__":
    main()
