"""Cấu hình tập trung cho đồ án IT3150 Project I (Lakehouse, Đồ thị & SQLite Serving)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
LOCAL_DATA_DIR = BASE_DIR / "data"


@dataclass(frozen=True)
class LakehouseConfig:
    """Cấu hình đường dẫn và tham số lưu trữ cho Lakehouse Parquet 3 tầng."""

    data_root: Path = LOCAL_DATA_DIR
    uci_dataset_url: str = os.getenv(
        "UCI_DATASET_URL",
        "https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip",
    )
    block_size_bytes: int = int(os.getenv("PARQUET_BLOCK_SIZE", str(128 * 1024 * 1024)))
    parquet_compression: str = os.getenv("PARQUET_COMPRESSION", "snappy")
    parquet_row_group_size_bytes: int = int(
        os.getenv("PARQUET_ROW_GROUP_SIZE", str(128 * 1024 * 1024)) # 128 MB
    )
    parquet_page_size_bytes: int = int(os.getenv("PARQUET_PAGE_SIZE", str(1 * 1024 * 1024)))
    parquet_enable_dictionary: bool = True  # Bật mã hóa từ điển (Dictionary Encoding) cho Parquet

    @property
    def raw_dir(self) -> Path:
        return self.data_root / "raw"

    @property
    def refined_dir(self) -> Path:
        return self.data_root / "refined"

    @property
    def partitioned_dir(self) -> Path:
        return self.data_root / "partitioned"

    @property
    def graph_dir(self) -> Path:
        return self.data_root / "graph"

    @property
    def experiments_dir(self) -> Path:
        return self.data_root / "experiments"

    @property
    def uci_zip_path(self) -> Path:
        return self.raw_dir / "online_retail_ii.zip"

    @property
    def uci_xlsx_path(self) -> Path:
        return self.raw_dir / "online_retail_II.xlsx"

    @property
    def raw_transactions_csv_file(self) -> Path:
        return self.raw_dir / "transactions_csv" / "uci_online_retail_ii.csv"

    @property
    def raw_products_csv_file(self) -> Path:
        return self.raw_dir / "products_csv" / "products_catalog.csv"

    @property
    def refined_transactions_unpartitioned_path(self) -> Path:
        return self.refined_dir / "transactions_parquet_unpartitioned"

    @property
    def refined_products_parquet_path(self) -> Path:
        return self.refined_dir / "products_parquet"

    @property
    def partitioned_transactions_path(self) -> Path:
        return self.partitioned_dir / "transactions_parquet_partitioned"

    @property
    def graph_vertices_path(self) -> Path:
        return self.graph_dir / "co_purchase_vertices"

    @property
    def graph_edges_path(self) -> Path:
        return self.graph_dir / "co_purchase_edges"

    @property
    def graph_backbone_edges_path(self) -> Path:
        return self.graph_dir / "co_purchase_backbone_edges"


@dataclass(frozen=True)
class GraphAnalyticsConfig:
    """Siêu tham số dựng đồ thị đồng mua hàng, Weighted PageRank và GraphFrames."""

    min_basket_size: int = int(os.getenv("GRAPH_MIN_BASKET_SIZE", "2"))
    max_basket_size: int = int(os.getenv("GRAPH_MAX_BASKET_SIZE", "80"))
    min_co_purchase_support: int = int(os.getenv("GRAPH_MIN_SUPPORT", "5"))
    min_lift: float = float(os.getenv("GRAPH_MIN_LIFT", "1.2"))
    full_top_k_neighbors: int = int(os.getenv("GRAPH_FULL_TOP_K", "25"))
    backbone_top_k: int = int(os.getenv("GRAPH_BACKBONE_TOP_K", "12"))
    pagerank_reset_prob: float = float(os.getenv("GRAPH_PR_RESET", "0.15"))
    pagerank_max_iter: int = int(os.getenv("GRAPH_PR_MAX_ITER", "15"))
    pagerank_tol: float = float(os.getenv("GRAPH_PR_TOL", "1e-7"))
    pagerank_checkpoint_interval: int = int(os.getenv("GRAPH_PR_CKPT_INT", "5"))
    lpa_max_iter: int = int(os.getenv("GRAPH_LPA_MAX_ITER", "10"))
    top_edges_per_product_serving: int = 15
    top_motifs_per_product_serving: int = 5


@dataclass(frozen=True)
class DatabaseConfig:
    """Cấu hình đường dẫn tệp cơ sở dữ liệu SQLite 3 tầng Serving."""

    sqlite_path: Path = LOCAL_DATA_DIR / "serving_layer.db"


LAKEHOUSE_CONFIG = LakehouseConfig()
GRAPH_CONFIG = GraphAnalyticsConfig()
DB_CONFIG = DatabaseConfig()
