"""Three Empirical Benchmarks (CLO3):
1. SQL Storage Benchmark: Raw CSV vs Unpartitioned Parquet vs Hive-Partitioned Parquet
   on 1.06M+ UCI Online Retail II transactions.
2. Spark Tuning Benchmark: Uncached (4p) vs Cached MEMORY_AND_DISK (8p) vs Over-Partitioned (32p)
   across Graph Build, GraphFrames PageRank, Weighted PageRank, LPA, and 2-Hop Motif.
3. Scaling Curve Benchmark (250K -> 1.07M -> 3.0M rows): Single-Thread Python (Pandas + CSR)
   vs Distributed PySpark (8 Partitions + Cache) from transaction table to graph + PageRank.
"""

from __future__ import annotations

import math
import shutil
import time
from collections import defaultdict
from itertools import combinations
from pathlib import Path

import pandas as pd
import psutil
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.analytics.weighted_pagerank import (
    run_weighted_pagerank_csr,
    run_weighted_pagerank_spark,
)
from src.config import GRAPH_CONFIG, LAKEHOUSE_CONFIG, GraphAnalyticsConfig, LakehouseConfig
from src.ingestion.uci_loader import scale_uci_transactions_for_benchmark
from src.pipeline.graph_builder import CoPurchaseGraphBuilder
from src.serving.db_client import ServingDatabaseClient
from src.storage.lakehouse_manager import cleanse_uci_transactions
from src.utils.logger import get_logger
from src.utils.spark_session import get_spark_session

logger = get_logger("PipelineBenchmarkRunner")


class PipelineBenchmarkRunner:
    """Executes all 3 measured performance benchmarks using time.perf_counter() and psutil."""

    def __init__(
        self,
        lakehouse_config: LakehouseConfig = LAKEHOUSE_CONFIG,
        graph_config: GraphAnalyticsConfig = GRAPH_CONFIG,
        db_client: ServingDatabaseClient | None = None,
    ) -> None:
        self.lakehouse_config = lakehouse_config
        self.graph_config = graph_config
        self.db_client = db_client or ServingDatabaseClient()

    # ------------------------------------------------------------------
    # 1. SQL STORAGE BENCHMARK (CSV vs Unpartitioned Parquet vs Partitioned Parquet)
    # ------------------------------------------------------------------
    def run_sql_storage_benchmark(self, persist_to_db: bool = True) -> pd.DataFrame:
        """Benchmark 4 analytical queries across Raw CSV, Refined Parquet, and Partitioned Parquet."""
        raw_csv = self.lakehouse_config.raw_transactions_csv_file
        ref_parquet = self.lakehouse_config.refined_transactions_unpartitioned_path
        part_parquet = self.lakehouse_config.partitioned_transactions_path
        prod_parquet = self.lakehouse_config.refined_products_parquet_path

        prod_df = pd.read_parquet(prod_parquet)
        csv_total_bytes = raw_csv.stat().st_size

        queries = [
            (
                "Q1_Peak_Season_Filter",
                "Lọc hóa đơn giá trị cao tháng 11/2011 (Line_Total >= 100)",
                "Selective Filter + Projection",
                ["Invoice", "Quantity", "Price", "InvoiceDate"],
                ["Invoice", "Line_Total", "year", "month"],
                {2011},
                {11},
            ),
            (
                "Q2_Country_Q4_Revenue",
                "Tổng hợp doanh thu theo Quốc gia Quý 4/2011",
                "Partition GroupBy Aggregation",
                ["Country", "Quantity", "Price", "Invoice", "InvoiceDate"],
                ["Country", "Line_Total", "Order_Status", "year", "month"],
                {2011},
                {10, 11, 12},
            ),
            (
                "Q3_Dec_Top_Products_Join",
                "Top 10 sản phẩm tháng 12/2010 (JOIN Catalog)",
                "Multi-Table Star Join + Agg",
                ["StockCode", "Quantity", "Price", "Invoice", "InvoiceDate"],
                ["StockCode", "Line_Total", "Order_Status", "year", "month"],
                {2010},
                {12},
            ),
            (
                "Q4_UK_Wholesale_Point",
                "Đếm dòng bán buôn tại Anh tháng 11/2010 (Quantity >= 24)",
                "Compound Predicate Pushdown",
                ["Country", "Quantity", "Invoice", "InvoiceDate"],
                ["Country", "Quantity", "Order_Status", "year", "month"],
                {2010},
                {11},
            ),
        ]

        rows: list[dict[str, object]] = []
        for qid, qname, qcomp, csv_cols, pq_cols, target_years, target_months in queries:
            csv_time, csv_rows, csv_ram = self._exec_csv_query(qid, raw_csv, prod_df)
            csv_mb = csv_total_bytes / (1024 * 1024)

            ref_time, ref_rows, ref_bytes, ref_ram = self._exec_parquet_query(
                qid,
                ref_parquet,
                prod_df,
                pq_cols,
                partitioned=False,
                target_years=target_years,
                target_months=target_months,
            )
            ref_mb = ref_bytes / (1024 * 1024)

            part_time, part_rows, part_bytes, part_ram = self._exec_parquet_query(
                qid,
                part_parquet,
                prod_df,
                pq_cols,
                partitioned=True,
                target_years=target_years,
                target_months=target_months,
            )
            part_mb = part_bytes / (1024 * 1024)

            _ = csv_cols
            arch_runs = [
                ("1. Raw CSV", csv_time, csv_mb, csv_rows, csv_ram, 1.0, 0.0, 0, 0),
                (
                    "2. Unpartitioned Parquet",
                    ref_time,
                    ref_mb,
                    ref_rows,
                    ref_ram,
                    round(csv_time / max(ref_time, 1e-4), 2),
                    round(max(0.0, (1.0 - ref_mb / max(csv_mb, 1e-4)) * 100.0), 2),
                    1,
                    0,
                ),
                (
                    "3. Partitioned Parquet",
                    part_time,
                    part_mb,
                    part_rows,
                    part_ram,
                    round(csv_time / max(part_time, 1e-4), 2),
                    round(max(0.0, (1.0 - part_mb / max(csv_mb, 1e-4)) * 100.0), 2),
                    1,
                    1,
                ),
            ]
            for arch, exec_t, read_mb, scanned, ram_mb, speedup, io_red, pp, pr in arch_runs:
                rows.append(
                    {
                        "query_id": qid,
                        "query_name": qname,
                        "query_complexity": qcomp,
                        "storage_architecture": arch,
                        "execution_time_sec": round(exec_t, 4),
                        "bytes_read_mb": round(read_mb, 3),
                        "rows_scanned": int(scanned),
                        "ram_usage_mb": round(ram_mb, 2),
                        "speedup_vs_csv": speedup,
                        "io_reduction_pct": io_red,
                        "predicate_pushdown_active": pp,
                        "partition_pruning_active": pr,
                    }
                )

        bench_df = pd.DataFrame(rows)
        if persist_to_db:
            self.db_client.write_dataframe(bench_df, "benchmark_results", if_exists="replace")
        logger.info("SQL Storage Benchmark complete (%d rows).", len(bench_df))
        return bench_df

    def _exec_csv_query(
        self, qid: str, raw_csv: Path, prod_df: pd.DataFrame
    ) -> tuple[float, int, float]:
        proc = psutil.Process()
        t0 = time.perf_counter()

        df = pd.read_csv(raw_csv, dtype={"Invoice": str, "StockCode": str})
        total_rows = len(df)
        ts = pd.to_datetime(df["InvoiceDate"], errors="coerce")
        years = ts.dt.year
        months = ts.dt.month
        qty = pd.to_numeric(df["Quantity"], errors="coerce").fillna(0.0)
        price = pd.to_numeric(df["Price"], errors="coerce").fillna(0.0)
        line_total = qty * price
        is_completed = ~df["Invoice"].fillna("").astype(str).str.upper().str.startswith("C")

        if qid == "Q1_Peak_Season_Filter":
            _ = int(((years == 2011) & (months == 11) & (line_total >= 100.0)).sum())
        elif qid == "Q2_Country_Q4_Revenue":
            mask = (years == 2011) & (months >= 10) & is_completed
            _ = line_total.loc[mask].groupby(df.loc[mask, "Country"]).sum()
        elif qid == "Q3_Dec_Top_Products_Join":
            mask = (years == 2010) & (months == 12) & is_completed
            sub = df.loc[mask, ["StockCode"]].copy()
            sub["Line_Total"] = line_total.loc[mask]
            merged = sub.merge(prod_df[["StockCode", "Description"]], on="StockCode", how="inner")
            _ = merged.groupby("StockCode")["Line_Total"].sum().nlargest(10)
        else:
            _ = int(
                (
                    (years == 2010)
                    & (months == 11)
                    & (df["Country"] == "United Kingdom")
                    & (qty >= 24)
                    & is_completed
                ).sum()
            )

        elapsed = time.perf_counter() - t0
        ram_mb = proc.memory_info().rss / (1024 * 1024)
        return elapsed, total_rows, ram_mb

    def _exec_parquet_query(
        self,
        qid: str,
        parquet_dir: Path,
        prod_df: pd.DataFrame,
        cols: list[str],
        partitioned: bool,
        target_years: set[int],
        target_months: set[int],
    ) -> tuple[float, int, int, float]:
        proc = psutil.Process()
        t0 = time.perf_counter()

        partitioning = "hive" if partitioned else None
        dataset = ds.dataset(str(parquet_dir), format="parquet", partitioning=partitioning)

        if qid == "Q1_Peak_Season_Filter":
            filt = (ds.field("year") == 2011) & (ds.field("month") == 11) & (ds.field("Line_Total") >= 100.0)
        elif qid == "Q2_Country_Q4_Revenue":
            filt = (ds.field("year") == 2011) & (ds.field("month") >= 10) & (ds.field("Order_Status") == "Completed")
        elif qid == "Q3_Dec_Top_Products_Join":
            filt = (ds.field("year") == 2010) & (ds.field("month") == 12) & (ds.field("Order_Status") == "Completed")
        else:
            filt = (
                (ds.field("year") == 2010)
                & (ds.field("month") == 11)
                & (ds.field("Country") == "United Kingdom")
                & (ds.field("Quantity") >= 24)
                & (ds.field("Order_Status") == "Completed")
            )

        table = dataset.to_table(columns=cols, filter=filt)
        if qid == "Q2_Country_Q4_Revenue":
            _ = table.to_pandas().groupby("Country")["Line_Total"].sum()
        elif qid == "Q3_Dec_Top_Products_Join":
            sub_pdf = table.to_pandas()
            _ = (
                sub_pdf.merge(prod_df[["StockCode", "Description"]], on="StockCode", how="inner")
                .groupby("StockCode")["Line_Total"]
                .sum()
                .nlargest(10)
            )
        else:
            _ = table.num_rows

        elapsed = time.perf_counter() - t0
        ram_mb = proc.memory_info().rss / (1024 * 1024)

        # Measure exact compressed Parquet column bytes touched after Partition Pruning & Projection
        bytes_scanned = 0
        scanned_rows = 0
        col_set = set(cols) - ({"year", "month"} if partitioned else set())
        for pq_file in sorted(parquet_dir.rglob("*.parquet")):
            if partitioned:
                y_parts = [p for p in pq_file.parts if p.startswith("year=")]
                m_parts = [p for p in pq_file.parts if p.startswith("month=")]
                if y_parts and int(y_parts[-1].split("=")[1]) not in target_years:
                    continue
                if m_parts and int(m_parts[-1].split("=")[1]) not in target_months:
                    continue
            pf = pq.ParquetFile(pq_file)
            scanned_rows += pf.metadata.num_rows
            for rg_i in range(pf.num_row_groups):
                rg = pf.metadata.row_group(rg_i)
                for col_i in range(rg.num_columns):
                    cmeta = rg.column(col_i)
                    if cmeta.path_in_schema in col_set:
                        bytes_scanned += cmeta.total_compressed_size

        return elapsed, scanned_rows, bytes_scanned, ram_mb

    # ------------------------------------------------------------------
    # 2. SPARK PARTITION & CACHE TUNING BENCHMARK
    # ------------------------------------------------------------------
    def run_spark_tuning_benchmark(
        self,
        spark: SparkSession | None = None,
        persist_to_db: bool = True,
    ) -> pd.DataFrame:
        """Compare 4p Uncached vs 8p Cached MEMORY_AND_DISK vs 32p Over-Partitioned on full UCI."""
        own_spark = False
        if spark is None:
            spark = get_spark_session(app_name="SparkTuningBenchmark", env="local")
            own_spark = True

        try:
            tx_df = spark.read.parquet(str(self.lakehouse_config.partitioned_transactions_path))
            prod_df = spark.read.parquet(str(self.lakehouse_config.refined_products_parquet_path))
            completed = tx_df.filter(F.col("Order_Status") == "Completed").cache()
            actual_tx_count = completed.count()

            configs = [
                (
                    "Uncached (4 Partitions)",
                    4,
                    False,
                    "Không cache đồ thị: Spark phải tính lại đồ thị qua từng bước PageRank, LPA, Motif",
                ),
                (
                    "Cached MEMORY_AND_DISK (8 Partitions)",
                    8,
                    True,
                    "Cấu hình tối ưu: 8 partitions cân bằng CPU cores + cache tái sử dụng đồ thị",
                ),
                (
                    "Over-Partitioned (32 Partitions)",
                    32,
                    True,
                    "Chia quá nhỏ 32 partitions cho đồ thị ~4.7K đỉnh làm tăng chi phí shuffle & lập lịch task",
                ),
            ]

            builder = CoPurchaseGraphBuilder(self.lakehouse_config, self.graph_config)
            proc = psutil.Process()
            rows: list[dict[str, object]] = []

            for label, parts, use_cache, note in configs:
                spark.conf.set("spark.sql.shuffle.partitions", str(parts))

                t0 = time.perf_counter()
                built = builder.build_from_dataframes(
                    tx_df=completed,
                    prod_df=prod_df,
                    num_partitions=parts,
                    cache_graphs=use_cache,
                    save_parquet=False,
                )
                v_cnt = built.vertices_df.count()
                e_cnt = built.full_edges_df.count()
                build_sec = time.perf_counter() - t0

                t_gf0 = time.perf_counter()
                gf_pr = built.full_graph.pageRank(
                    resetProbability=self.graph_config.pagerank_reset_prob,
                    maxIter=self.graph_config.pagerank_max_iter,
                )
                _ = gf_pr.vertices.count()
                gf_pr_sec = time.perf_counter() - t_gf0
                gf_pr.vertices.unpersist(blocking=False)
                gf_pr.edges.unpersist(blocking=False)

                t_wpr0 = time.perf_counter()
                wpr_df, _ = run_weighted_pagerank_spark(
                    vertices_df=built.vertices_df,
                    edges_df=built.full_edges_df,
                    reset_prob=self.graph_config.pagerank_reset_prob,
                    max_iter=self.graph_config.pagerank_max_iter,
                    tol=self.graph_config.pagerank_tol,
                    checkpoint_interval=self.graph_config.pagerank_checkpoint_interval,
                )
                _ = wpr_df.count()
                wpr_sec = time.perf_counter() - t_wpr0

                t_lpa0 = time.perf_counter()
                lpa_res = built.full_graph.labelPropagation(maxIter=self.graph_config.lpa_max_iter)
                _ = lpa_res.count()
                lpa_sec = time.perf_counter() - t_lpa0
                lpa_res.unpersist(blocking=False)

                t_motif0 = time.perf_counter()
                motifs = built.backbone_graph.find("(a)-[e1]->(b); (b)-[e2]->(c); !(a)-[]->(c)").filter(
                    F.col("a.id") != F.col("c.id")
                )
                _ = motifs.count()
                motif_sec = time.perf_counter() - t_motif0

                total_sec = build_sec + gf_pr_sec + wpr_sec + lpa_sec + motif_sec
                peak_ram = proc.memory_info().rss / (1024 * 1024)

                if use_cache:
                    built.vertices_df.unpersist(blocking=False)
                    built.full_edges_df.unpersist(blocking=False)
                    built.backbone_edges_df.unpersist(blocking=False)

                rows.append(
                    {
                        "engine_config": label,
                        "partitions": parts,
                        "cache_enabled": 1 if use_cache else 0,
                        "num_transactions": int(actual_tx_count),
                        "num_baskets": int(built.total_baskets),
                        "num_vertices": int(v_cnt),
                        "num_edges": int(e_cnt),
                        "graph_build_sec": round(build_sec, 4),
                        "gf_pagerank_sec": round(gf_pr_sec, 4),
                        "weighted_pagerank_sec": round(wpr_sec, 4),
                        "lpa_sec": round(lpa_sec, 4),
                        "motif_sec": round(motif_sec, 4),
                        "total_time_sec": round(total_sec, 4),
                        "peak_ram_mb": round(peak_ram, 2),
                        "notes": note,
                    }
                )
                logger.info("Spark Tuning [%s] finished in %.2fs", label, total_sec)

            completed.unpersist(blocking=False)
            spark.conf.set("spark.sql.shuffle.partitions", "8")
            tuning_df = pd.DataFrame(rows)
            if persist_to_db:
                self.db_client.write_dataframe(
                    tuning_df, "graph_benchmark_results", if_exists="replace"
                )
            logger.info("Spark Tuning Benchmark complete (%d configs).", len(tuning_df))
            return tuning_df
        finally:
            if own_spark:
                spark.stop()

    # ------------------------------------------------------------------
    # 3. SCALING CURVE BENCHMARK (250K -> 1.07M -> 3.0M ROWS)
    # ------------------------------------------------------------------
    def run_scaling_curve_benchmark(
        self,
        spark: SparkSession | None = None,
        scale_points: tuple[tuple[str, int], ...] | None = None,
        persist_to_db: bool = True,
    ) -> pd.DataFrame:
        """Benchmark Single-Thread Python (Pandas+CSR) vs Distributed PySpark across 250K -> 1.07M -> 3.0M."""
        own_spark = False
        if spark is None:
            spark = get_spark_session(app_name="ScalingCurveBenchmark", env="local")
            own_spark = True

        raw_tx_df = pd.read_csv(
            self.lakehouse_config.raw_transactions_csv_file,
            dtype={"Invoice": str, "StockCode": str, "Customer_ID": str},
        )
        prod_df = pd.read_csv(
            self.lakehouse_config.raw_products_csv_file,
            dtype={"StockCode": str},
        )
        if scale_points is None:
            scale_points = (
                ("250K", 250_000),
                ("1.07M (UCI Raw)", len(raw_tx_df)),
                ("3.0M", 3_000_000),
            )

        tmp_root = self.lakehouse_config.experiments_dir / "scaling_tmp"
        if tmp_root.exists():
            shutil.rmtree(tmp_root)
        tmp_root.mkdir(parents=True, exist_ok=True)

        prod_spark_df = spark.read.parquet(str(self.lakehouse_config.refined_products_parquet_path)).cache()
        _ = prod_spark_df.count()
        builder = CoPurchaseGraphBuilder(self.lakehouse_config, self.graph_config)
        proc = psutil.Process()
        rows: list[dict[str, object]] = []

        try:
            spark.conf.set("spark.sql.shuffle.partitions", "8")
            for scale_label, target_rows in scale_points:
                scaled_raw = scale_uci_transactions_for_benchmark(raw_tx_df, target_rows=target_rows, seed=42)
                clean_scaled, _ = cleanse_uci_transactions(scaled_raw, prod_df)
                completed_pdf = clean_scaled[clean_scaled["Order_Status"] == "Completed"].copy()

                scale_dir = tmp_root / f"rows_{target_rows}"
                scale_dir.mkdir(parents=True, exist_ok=True)
                pq_path = scale_dir / "completed.parquet"
                pq.write_table(pa.Table.from_pandas(completed_pdf, preserve_index=False), pq_path, compression="snappy")

                # Engine A: Single-Thread Python (Pandas + CSR Weighted PageRank)
                t_py0 = time.perf_counter()
                py_baskets, py_v, py_edges, py_build_sec = self._build_graph_single_thread_python(
                    completed_pdf, prod_df
                )
                t_py_pr0 = time.perf_counter()
                _, _ = run_weighted_pagerank_csr(
                    vertex_ids=prod_df["StockCode"].astype(str).tolist(),
                    edges=py_edges,
                    reset_prob=self.graph_config.pagerank_reset_prob,
                    max_iter=self.graph_config.pagerank_max_iter,
                    tol=self.graph_config.pagerank_tol,
                )
                py_pr_sec = time.perf_counter() - t_py_pr0
                py_total = time.perf_counter() - t_py0
                py_ram = proc.memory_info().rss / (1024 * 1024)

                rows.append(
                    {
                        "scale_label": scale_label,
                        "target_rows": int(target_rows),
                        "engine_name": "Single-Thread Python (Pandas + CSR)",
                        "clean_completed_rows": int(len(completed_pdf)),
                        "num_baskets": int(py_baskets),
                        "num_vertices": int(py_v),
                        "num_edges": int(len(py_edges)),
                        "etl_and_build_sec": round(py_build_sec, 4),
                        "pagerank_sec": round(py_pr_sec, 4),
                        "total_time_sec": round(py_total, 4),
                        "peak_ram_mb": round(py_ram, 2),
                        "growth_vs_250k": 1.0,
                    }
                )

                # Engine B: Distributed PySpark (8 Partitions + MEMORY_AND_DISK)
                t_sp0 = time.perf_counter()
                sp_tx = spark.read.parquet(str(pq_path))
                built = builder.build_from_dataframes(
                    tx_df=sp_tx,
                    prod_df=prod_spark_df,
                    num_partitions=8,
                    cache_graphs=True,
                    save_parquet=False,
                )
                sp_v = built.vertices_df.count()
                sp_e = built.full_edges_df.count()
                sp_build_sec = time.perf_counter() - t_sp0

                t_sp_pr0 = time.perf_counter()
                wpr_df, _ = run_weighted_pagerank_spark(
                    vertices_df=built.vertices_df,
                    edges_df=built.full_edges_df,
                    reset_prob=self.graph_config.pagerank_reset_prob,
                    max_iter=self.graph_config.pagerank_max_iter,
                    tol=self.graph_config.pagerank_tol,
                    checkpoint_interval=self.graph_config.pagerank_checkpoint_interval,
                )
                _ = wpr_df.count()
                sp_pr_sec = time.perf_counter() - t_sp_pr0
                sp_total = time.perf_counter() - t_sp0
                sp_ram = proc.memory_info().rss / (1024 * 1024)

                built.vertices_df.unpersist(blocking=False)
                built.full_edges_df.unpersist(blocking=False)
                built.backbone_edges_df.unpersist(blocking=False)

                rows.append(
                    {
                        "scale_label": scale_label,
                        "target_rows": int(target_rows),
                        "engine_name": "Distributed PySpark (8 Partitions + Cache)",
                        "clean_completed_rows": int(len(completed_pdf)),
                        "num_baskets": int(built.total_baskets),
                        "num_vertices": int(sp_v),
                        "num_edges": int(sp_e),
                        "etl_and_build_sec": round(sp_build_sec, 4),
                        "pagerank_sec": round(sp_pr_sec, 4),
                        "total_time_sec": round(sp_total, 4),
                        "peak_ram_mb": round(sp_ram, 2),
                        "growth_vs_250k": 1.0,
                    }
                )
                logger.info(
                    "Scaling %s (%d clean rows): Python=%.3fs | PySpark=%.3fs",
                    scale_label,
                    len(completed_pdf),
                    py_total,
                    sp_total,
                )

            scale_df = pd.DataFrame(rows)
            for eng in scale_df["engine_name"].unique():
                eng_mask = scale_df["engine_name"] == eng
                base_val = float(scale_df.loc[eng_mask].sort_values("target_rows").iloc[0]["total_time_sec"])
                scale_df.loc[eng_mask, "growth_vs_250k"] = (
                    scale_df.loc[eng_mask, "total_time_sec"] / max(base_val, 1e-4)
                ).round(2)

            if persist_to_db:
                self.db_client.write_dataframe(
                    scale_df, "scaling_benchmark_results", if_exists="replace"
                )
            return scale_df
        finally:
            prod_spark_df.unpersist(blocking=False)
            if tmp_root.exists():
                shutil.rmtree(tmp_root, ignore_errors=True)
            if own_spark:
                spark.stop()

    def _build_graph_single_thread_python(
        self,
        completed_pdf: pd.DataFrame,
        prod_df: pd.DataFrame,
    ) -> tuple[int, int, pd.DataFrame, float]:
        """Single-thread Python baseline constructing exact same Co-Purchase graph."""
        t0 = time.perf_counter()
        valid_skus = set(prod_df["StockCode"].astype(str))
        raw_baskets: dict[str, set[str]] = defaultdict(set)

        for inv, sku in zip(
            completed_pdf["Invoice"].astype(str),
            completed_pdf["StockCode"].astype(str),
            strict=True,
        ):
            if sku in valid_skus:
                raw_baskets[inv].add(sku)

        min_b = self.graph_config.min_basket_size
        max_b = self.graph_config.max_basket_size
        valid_baskets = {inv: items for inv, items in raw_baskets.items() if min_b <= len(items) <= max_b}

        total_baskets = len(valid_baskets)
        item_orders: dict[str, int] = defaultdict(int)
        pair_counts: dict[tuple[str, str], int] = defaultdict(int)

        for items in valid_baskets.values():
            sorted_items = sorted(items)
            for sku in sorted_items:
                item_orders[sku] += 1
            for u, v in combinations(sorted_items, 2):
                pair_counts[(u, v)] += 1

        min_sup = self.graph_config.min_co_purchase_support
        min_lift = self.graph_config.min_lift
        top_k = self.graph_config.full_top_k_neighbors

        adj: dict[str, list[tuple[str, float, int]]] = defaultdict(list)
        for (u, v), cnt in pair_counts.items():
            if cnt < min_sup:
                continue
            lift = (cnt * total_baskets) / max(item_orders[u] * item_orders[v], 1)
            if lift < min_lift:
                continue
            weight = cnt * math.log1p(lift)
            adj[u].append((v, weight, cnt))
            adj[v].append((u, weight, cnt))

        edge_rows: list[tuple[str, str, float]] = []
        for u, nbrs in adj.items():
            nbrs.sort(key=lambda x: (-x[1], -x[2], x[0]))
            for v, weight, _ in nbrs[:top_k]:
                edge_rows.append((u, v, weight))

        edges_pdf = pd.DataFrame(edge_rows, columns=["src", "dst", "edge_weight"])
        elapsed = time.perf_counter() - t0
        return total_baskets, len(valid_skus), edges_pdf, elapsed
