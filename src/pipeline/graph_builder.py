"""Distributed Product Co-Purchase Graph Builder using PySpark & GraphFrames.

4-Step Algorithmic Specification:
1. Mathematical Modeling:
   - Each valid completed invoice with 2 <= |B| <= 80 distinct StockCodes defines a retail basket.
   - Vertices V = products_catalog (StockCode); directed edges (u -> v) exist when
     co_purchase_count = |B(u) ∩ B(v)| >= min_support and lift(u, v) >= min_lift.
   - Edge weights:
       confidence(u -> v) = co_purchase_count / |B(u)|
       lift(u, v)          = (co_purchase_count * total_baskets) / (|B(u)| * |B(v)|)
       jaccard(u, v)       = co_purchase_count / (|B(u)| + |B(v)| - co_purchase_count)
       edge_weight(u -> v) = co_purchase_count * ln(1 + lift(u, v))
   - Bounded-degree backbone G_backbone (top-K outgoing edges per vertex) bounds 2-hop Motif
     search complexity to O(|V| * K^2).
2. Asymptotic Bounds & Bottlenecks:
   - Self-join on Invoice dominates shuffle I/O: O(sum_b |b|^2 / P).
   - Half-matrix ordering (a.StockCode < b.StockCode) halves shuffle volume before symmetric
     projection; filtering wholesale outlier baskets (|b| > 80) prevents O(k^2) clique blowup.
3. Loop Invariant & Complexity:
   - Vertex Closure Invariant: ∀(u, v) ∈ E: u ∈ V ∧ v ∈ V ∧ u ≠ v.
   - Time: O((|T| + |E_raw|) log(|T|/P)) distributed sort/aggregate.
   - Space: O(|V| + |E|) persisted with StorageLevel.MEMORY_AND_DISK and KryoSerializer.
4. Adversarial Edge Cases:
   - Empty transactions (N=0), single-item baskets (|E|=0), wholesale clique orders (|B|>80),
     self-loops (u==v), cancelled orders ('C...'), and products missing from catalog.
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
    """Container holding Full Co-Purchase GraphFrame and Bounded-Degree Backbone."""

    full_graph: GraphFrame
    backbone_graph: GraphFrame
    vertices_df: DataFrame
    full_edges_df: DataFrame
    backbone_edges_df: DataFrame
    total_baskets: int


class CoPurchaseGraphBuilder:
    """Constructs Co-Purchase GraphFrames from cleaned Parquet transaction & product tables."""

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
        """Load Partitioned Parquet tables and build Co-Purchase GraphFrames."""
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
        """Build full and backbone Co-Purchase GraphFrames directly from Spark DataFrames."""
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

        # Product revenue & order totals over completed transactions
        prod_stats = completed_tx.groupBy("StockCode").agg(
            F.countDistinct("Invoice").cast("long").alias("total_orders"),
            F.sum("Quantity").cast("long").alias("total_quantity"),
            F.round(F.sum("Line_Total"), 2).cast("double").alias("total_revenue"),
        )

        # Canonical vertices DataFrame (column 'id' required by GraphFrames)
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

        # Deduplicate (Invoice, StockCode) and enforce vertex closure u in V
        valid_ids = vertices_base.select(F.col("id").alias("StockCode"))
        baskets_raw = (
            completed_tx.select("Invoice", "StockCode")
            .dropDuplicates(["Invoice", "StockCode"])
            .join(valid_ids, on="StockCode", how="inner")
        )

        # Filter baskets to [min_basket_size, max_basket_size] to drop 1-item baskets and
        # extreme wholesale outlier orders that create O(k^2) noisy cliques.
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

        # Basket-universe appearance counts keep 0 < confidence <= 1 and 0 < jaccard <= 1
        basket_item_orders = baskets.groupBy("StockCode").agg(
            F.count("*").cast("long").alias("basket_orders")
        )

        # Half-matrix self-join (a.StockCode < b.StockCode) cuts shuffle pairs by 50%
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

        # Project undirected pairs into symmetric directed edges (u -> v and v -> u)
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

        # Keep top-K outgoing neighbors per source vertex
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
