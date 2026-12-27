"""Bộ xây dựng đồ thị đồng mua hàng sản phẩm phân tán bằng PySpark & GraphFrames.

Đặc tả thuật toán 4 bước:
1. Mô hình hóa toán học:
   - Mỗi hóa đơn Completed có từ 2 đến 80 mã StockCode khác nhau tạo thành 1 giỏ hàng hợp lệ.
   - Đỉnh V = danh mục sản phẩm (products_catalog); cạnh có hướng (u -> v) tồn tại khi
     co_purchase_count = |B(u) ∩ B(v)| >= min_support và lift(u, v) >= min_lift.
   - Trọng số cạnh:
       confidence(u -> v)  = co_purchase_count / |B(u)|
       lift(u, v)          = (co_purchase_count * total_baskets) / (|B(u)| * |B(v)|)
       jaccard(u, v)       = co_purchase_count / (|B(u)| + |B(v)| - co_purchase_count)
       edge_weight(u -> v) = co_purchase_count * ln(1 + lift(u, v))
   - Đồ thị xương sống Backbone (top-K cạnh mạnh nhất mỗi đỉnh) giới hạn chi phí tìm
     Motif 2 bước ở mức O(|V| * K^2).
2. Độ phức tạp & điểm nghẽn:
   - Phép tự nối theo Invoice chiếm phần lớn chi phí shuffle: O(sum_b |b|^2 / P).
   - Half-Matrix Self-Join (a.StockCode < b.StockCode) giảm 50% lượng cặp trước khi chiếu đối xứng;
     chặn giỏ ngoại lai (|b| > 80) ngăn bùng nổ clique O(k^2).
3. Bất biến & bộ nhớ:
   - Bất biến đóng đỉnh: với mọi cạnh (u, v) ∈ E thì u ∈ V, v ∈ V và u != v.
   - Không gian lưu trữ: O(|V| + |E|), giữ cache bằng StorageLevel.MEMORY_AND_DISK.
4. Trường hợp biên cần xử lý:
   - Tập giao dịch rỗng (N=0), giỏ 1 món (|E|=0), đơn bán buôn >80 món, cạnh tự khuyên (u==v),
     đơn hủy ('C...') và mã hàng không nằm trong danh mục.
"""

from __future__ import annotations

import shutil
from dataclasses import dataclass
from pathlib import Path

from graphframes import GraphFrame
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.config import GRAPH_CONFIG, LAKEHOUSE_CONFIG, GraphAnalyticsConfig, LakehouseConfig
from src.utils.logger import get_logger

logger = get_logger("CoPurchaseGraphBuilder")


@dataclass
class BuiltCoPurchaseGraphs:
    """Cấu trúc chứa đồng thời đồ thị đầy đủ (Full top-25) và đồ thị xương sống (Backbone top-12)."""

    full_graph: GraphFrame
    backbone_graph: GraphFrame
    vertices_df: DataFrame
    full_edges_df: DataFrame
    backbone_edges_df: DataFrame
    total_baskets: int


"""Mỗi sản phẩm là 1 đỉnh (|V| = 4,743). Hai món hay nằm chung một giỏ hàng sẽ có cạnh nối với nhau."""

class CoPurchaseGraphBuilder:
    """Xây dựng đồ thị đồng mua hàng từ bảng giao dịch và danh mục sản phẩm Parquet sạch."""

    def __init__(
        self,
        lakehouse_config: LakehouseConfig = LAKEHOUSE_CONFIG,
        graph_config: GraphAnalyticsConfig = GRAPH_CONFIG,
    ) -> None:
        self.lakehouse_config = lakehouse_config
        self.graph_config = graph_config

    def build_from_parquet(
        self,
        spark: SparkSession,
        num_partitions: int | None = None,
        cache_graphs: bool = True,
        save_parquet: bool = True,
    ) -> BuiltCoPurchaseGraphs:
        """Đọc dữ liệu từ tầng Partitioned Parquet rồi gọi hàm dựng đồ thị trên DataFrame."""
        tx_df = spark.read.parquet(str(self.lakehouse_config.partitioned_transactions_path))
        prod_df = spark.read.parquet(str(self.lakehouse_config.refined_products_parquet_path))
        return self.build_from_dataframes(
            tx_df=tx_df,
            prod_df=prod_df,
            num_partitions=num_partitions,
            cache_graphs=cache_graphs,
            save_parquet=save_parquet,
        )

    def build_from_dataframes(
        self,
        tx_df: DataFrame,
        prod_df: DataFrame,
        num_partitions: int | None = None,
        cache_graphs: bool = True,
        save_parquet: bool = False,
        min_support: int | None = None,
        min_lift: float | None = None,
        min_basket_size: int | None = None,
        max_basket_size: int | None = None,
    ) -> BuiltCoPurchaseGraphs:
        """Xây dựng đồ thị Full và Backbone trực tiếp từ Spark DataFrame giao dịch và danh mục."""
        eff_min_support = (
            self.graph_config.min_co_purchase_support if min_support is None else min_support
        )
        eff_min_lift = self.graph_config.min_lift if min_lift is None else min_lift
        eff_min_basket = (
            self.graph_config.min_basket_size if min_basket_size is None else min_basket_size
        )
        eff_max_basket = (
            self.graph_config.max_basket_size if max_basket_size is None else max_basket_size
        )

        completed_tx = tx_df.filter(
            (F.col("Order_Status") == "Completed")
            & F.col("Invoice").isNotNull()
            & F.col("StockCode").isNotNull()
        )

        # Tổng hợp số đơn, số lượng và doanh thu hoàn tất của từng mã sản phẩm
        prod_stats = completed_tx.groupBy("StockCode").agg(
            F.countDistinct("Invoice").cast("long").alias("total_orders"),
            F.sum("Quantity").cast("long").alias("total_quantity"),
            F.round(F.sum("Line_Total"), 2).cast("double").alias("total_revenue"),
        )

        # Tạo bảng đỉnh chuẩn (GraphFrames bắt buộc cột khóa định danh tên là 'id')
        vertices_base = (
            prod_df.select(
                F.col("StockCode").alias("id"),
                F.col("Description").alias("product_name"),
                F.col("Unit_Price").cast("double").alias("unit_price"),
            )
            .dropDuplicates(["id"])
            .join(prod_stats, F.col("id") == F.col("StockCode"), how="left")
            .drop("StockCode")
            .fillna({"total_orders": 0, "total_quantity": 0, "total_revenue": 0.0})
        )

        if num_partitions and num_partitions > 0:
            vertices_base = vertices_base.repartition(num_partitions, "id")

        # Loại trùng (Invoice, StockCode) và inner-join catalog để đảm bảo bất biến đóng đỉnh u ∈ V
        valid_ids = vertices_base.select(F.col("id").alias("StockCode"))
        baskets_raw = (
            completed_tx.select("Invoice", "StockCode")
            .dropDuplicates(["Invoice", "StockCode"])
            .join(valid_ids, on="StockCode", how="inner")
        )

        # Chỉ giữ giỏ trong [min_basket_size, max_basket_size]: loại giỏ 1 món (0 cạnh)
        # và loại đơn bán buôn quá lớn gây clique nhiễu O(k^2) và lệch tải shuffle
        basket_sizes = (
            baskets_raw.groupBy("Invoice")
            .agg(F.count("*").alias("basket_size"))
            .filter((F.col("basket_size") >= eff_min_basket) & (F.col("basket_size") <= eff_max_basket))
            .select("Invoice")
        )
        baskets = baskets_raw.join(basket_sizes, on="Invoice", how="inner")
        if num_partitions and num_partitions > 0:
            baskets = baskets.repartition(num_partitions, "Invoice")

        if cache_graphs:
            baskets = baskets.persist(StorageLevel.MEMORY_AND_DISK)

        total_baskets = baskets.select("Invoice").distinct().count()

        if total_baskets == 0 or vertices_base.limit(1).count() == 0:
            if cache_graphs:
                baskets.unpersist(blocking=False)
            empty_edges = self._empty_edges_df(baskets.sparkSession)
            if cache_graphs:
                vertices_base = vertices_base.persist(StorageLevel.MEMORY_AND_DISK)
                empty_edges = empty_edges.persist(StorageLevel.MEMORY_AND_DISK)
            full_graph = GraphFrame(vertices_base, empty_edges)
            backbone_graph = GraphFrame(vertices_base, empty_edges)
            return BuiltCoPurchaseGraphs(
                full_graph=full_graph,
                backbone_graph=backbone_graph,
                vertices_df=vertices_base,
                full_edges_df=empty_edges,
                backbone_edges_df=empty_edges,
                total_baskets=0,
            )

        # Đếm số giỏ chứa từng SKU ngay trên tập giỏ [2, 80] để giữ 0 < confidence <= 1 và 0 < jaccard <= 1
        basket_item_orders = baskets.groupBy("StockCode").agg(
            F.count("*").cast("long").alias("basket_orders")
        )

        # Half-Matrix Self-Join (a.StockCode < b.StockCode): cắt 50% cặp sinh ra và bỏ tự khuyên (u == v)
        b_left = baskets.alias("a")
        b_right = baskets.alias("b")
        undirected_pairs = (
            b_left.join(
                b_right,
                (F.col("a.Invoice") == F.col("b.Invoice"))
                & (F.col("a.StockCode") < F.col("b.StockCode")),
                how="inner",
            )
            .groupBy(
                F.col("a.StockCode").alias("u"),
                F.col("b.StockCode").alias("v"),
            )
            .agg(F.count("*").cast("long").alias("co_purchase_count"))
            .filter(F.col("co_purchase_count") >= eff_min_support)
        )

        if cache_graphs:
            baskets.unpersist(blocking=False)

        # Chiếu mỗi cặp vô hướng (u, v) thành 2 cạnh có hướng đối xứng (u -> v và v -> u)
        directed_raw = undirected_pairs.select(
            F.col("u").alias("src"),
            F.col("v").alias("dst"),
            F.col("co_purchase_count"),
        ).unionByName(
            undirected_pairs.select(
                F.col("v").alias("src"),
                F.col("u").alias("dst"),
                F.col("co_purchase_count"),
            )
        )

        edges_scored = (
            directed_raw.join(
                basket_item_orders.select(
                    F.col("StockCode").alias("src"), F.col("basket_orders").alias("src_orders")
                ),
                on="src",
                how="inner",
            )
            .join(
                basket_item_orders.select(
                    F.col("StockCode").alias("dst"), F.col("basket_orders").alias("dst_orders")
                ),
                on="dst",
                how="inner",
            )
            .filter((F.col("src") != F.col("dst")) & (F.col("src_orders") > 0) & (F.col("dst_orders") > 0))
            .withColumn("confidence", F.col("co_purchase_count") / F.col("src_orders"))
            .withColumn(
                "lift",
                (F.col("co_purchase_count") * F.lit(float(total_baskets)))
                / (F.col("src_orders") * F.col("dst_orders")),
            )
            .withColumn(
                "jaccard",
                F.col("co_purchase_count")
                / (F.col("src_orders") + F.col("dst_orders") - F.col("co_purchase_count")),
            )
            .filter(F.col("lift") >= eff_min_lift)
            .withColumn("edge_weight", F.col("co_purchase_count") * F.log1p(F.col("lift")))
            .drop("src_orders", "dst_orders")
        )

        # Chỉ giữ top-K cạnh ra có trọng số mạnh nhất trên mỗi đỉnh (Full: 25, Backbone: 12)
        out_win = Window.partitionBy("src").orderBy(
            F.desc("edge_weight"), F.desc("co_purchase_count"), F.asc("dst")
        )
        ranked_edges = edges_scored.withColumn("neighbor_rank", F.row_number().over(out_win))

        full_edges = ranked_edges.filter(
            F.col("neighbor_rank") <= self.graph_config.full_top_k_neighbors
        ).drop("neighbor_rank")
        backbone_edges = ranked_edges.filter(
            F.col("neighbor_rank") <= self.graph_config.backbone_top_k
        ).drop("neighbor_rank")

        if num_partitions and num_partitions > 0:
            full_edges = full_edges.repartition(num_partitions, "src")
            backbone_edges = backbone_edges.repartition(num_partitions, "src")

        if cache_graphs:
            vertices_base = vertices_base.persist(StorageLevel.MEMORY_AND_DISK)
            full_edges = full_edges.persist(StorageLevel.MEMORY_AND_DISK)
            backbone_edges = backbone_edges.persist(StorageLevel.MEMORY_AND_DISK)
            _ = vertices_base.count()
            _ = full_edges.count()
            _ = backbone_edges.count()

        if save_parquet:
            self._save_graph_parquet(vertices_base, full_edges, backbone_edges)

        full_graph = GraphFrame(vertices_base, full_edges)
        backbone_graph = GraphFrame(vertices_base, backbone_edges)

        logger.info(
            "Built Co-Purchase Graphs | ValidBaskets=%d | |V|=%d | |E_full|=%d | |E_backbone|=%d",
            total_baskets,
            vertices_base.count(),
            full_edges.count(),
            backbone_edges.count(),
        )
        return BuiltCoPurchaseGraphs(
            full_graph=full_graph,
            backbone_graph=backbone_graph,
            vertices_df=vertices_base,
            full_edges_df=full_edges,
            backbone_edges_df=backbone_edges,
            total_baskets=total_baskets,
        )

    def _save_graph_parquet(
        self,
        vertices_df: DataFrame,
        full_edges_df: DataFrame,
        backbone_edges_df: DataFrame,
    ) -> None:
        targets: list[tuple[DataFrame, Path]] = [
            (vertices_df, self.lakehouse_config.graph_vertices_path),
            (full_edges_df, self.lakehouse_config.graph_edges_path),
            (backbone_edges_df, self.lakehouse_config.graph_backbone_edges_path),
        ]
        for df, path in targets:
            if path.exists():
                shutil.rmtree(path)
            path.parent.mkdir(parents=True, exist_ok=True)
            df.write.mode("overwrite").parquet(str(path))

    @staticmethod
    def _empty_edges_df(spark: SparkSession) -> DataFrame:
        from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

        schema = StructType(
            [
                StructField("src", StringType(), False),
                StructField("dst", StringType(), False),
                StructField("co_purchase_count", LongType(), False),
                StructField("confidence", DoubleType(), False),
                StructField("lift", DoubleType(), False),
                StructField("jaccard", DoubleType(), False),
                StructField("edge_weight", DoubleType(), False),
            ]
        )
        return spark.createDataFrame([], schema=schema)
