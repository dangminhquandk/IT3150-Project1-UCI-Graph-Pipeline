"""Bộ phân tích đồ thị đồng mua hàng: kết hợp Weighted PageRank tự cài đặt và GraphFrames 0.8.3.

Gồm 4 phần chính:
1. Weighted PageRank (chạy song song trên PySpark và CSR để đối chứng sai số L1 < 1e-7).
2. GraphFrames Unweighted PageRank (chuẩn hóa tổng về 1.0 để so sánh công bằng với bản có trọng số).
3. GraphFrames Label Propagation (LPA) kèm tự động đặt tên cụm theo từ khóa trọng số cao.
4. GraphFrames 2-Hop Motif `(a)-[e1]->(b); (b)-[e2]->(c); !(a)-[]->(c)` gợi ý bán chéo bắc cầu.
"""

from __future__ import annotations

import re
from collections import Counter

import pandas as pd
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from src.analytics.weighted_pagerank import (
    run_weighted_pagerank_csr,
    run_weighted_pagerank_spark,
)
from src.config import GRAPH_CONFIG, GraphAnalyticsConfig
from src.pipeline.graph_builder import BuiltCoPurchaseGraphs
from src.serving.db_client import ServingDatabaseClient
from src.utils.logger import get_logger

logger = get_logger("ProductGraphAnalyzer")

DESC_STOPWORDS = frozenset(
    {
        "SET",
        "OF",
        "THE",
        "AND",
        "WITH",
        "IN",
        "ON",
        "FOR",
        "TO",
        "PACK",
        "PCS",
        "PIECE",
        "PIECES",
        "SMALL",
        "MEDIUM",
        "LARGE",
        "MINI",
        "RED",
        "BLUE",
        "PINK",
        "WHITE",
        "BLACK",
        "GREEN",
        "YELLOW",
        "SILVER",
        "GOLD",
        "CREAM",
        "COLOUR",
        "ASSORTED",
        "DESIGN",
        "STYLE",
        "VINTAGE",
        "RETRO",
    }
)


def _extract_top_keywords(descriptions: pd.Series, weights: pd.Series, top_n: int = 3) -> list[str]:
    """Trích xuất các từ khóa mô tả nổi bật nhất của một cụm sản phẩm (cân theo trọng số PageRank)."""
    token_scores: Counter[str] = Counter()
    for desc, w in zip(descriptions, weights, strict=True):
        tokens = re.findall(r"[A-Z]{3,}", str(desc).upper())
        seen_in_prod: set[str] = set()
        for tok in tokens:
            if tok in DESC_STOPWORDS or tok in seen_in_prod:
                continue
            seen_in_prod.add(tok)
            token_scores[tok] += float(w) + 1e-4
    return [tok.title() for tok, _ in token_scores.most_common(top_n)]


class ProductGraphAnalyzer:
    """Điều phối chạy Weighted PageRank (Spark & CSR), GraphFrames PR, LPA và gợi ý 2-Hop Motif."""

    def __init__(
        self,
        graph_config: GraphAnalyticsConfig = GRAPH_CONFIG,
        db_client: ServingDatabaseClient | None = None,
    ) -> None:
        self.graph_config = graph_config
        self.db_client = db_client or ServingDatabaseClient()

    def run_analytics(
        self,
        graphs: BuiltCoPurchaseGraphs,
        persist_to_db: bool = True,
    ) -> dict[str, pd.DataFrame]:
        """Thực thi toàn bộ thuật toán đồ thị và trả về dict các bảng DataFrame sẵn sàng ghi vào SQLite."""
        v_count = graphs.vertices_df.count()
        e_count = graphs.full_edges_df.count()

        if v_count == 0 or e_count == 0:
            logger.warning(
                "Empty or edgeless graph (|V|=%d, |E|=%d); returning empty metrics.",
                v_count,
                e_count,
            )
            empty_results = self._empty_outputs(graphs.vertices_df)
            if persist_to_db:
                for table_name, pdf in empty_results.items():
                    self.db_client.write_dataframe(pdf, table_name, if_exists="replace")
            return empty_results

        g_full = graphs.full_graph
        g_backbone = graphs.backbone_graph

        # 1. Tính bậc vào (in_degree), bậc ra (out_degree) và tổng trọng số cạnh ra (weighted_degree)
        in_deg = g_full.inDegrees.withColumnRenamed("inDegree", "in_degree")
        out_deg = g_full.outDegrees.withColumnRenamed("outDegree", "out_degree")
        w_deg = graphs.full_edges_df.groupBy(F.col("src").alias("id")).agg(
            F.round(F.sum("edge_weight"), 2).cast("double").alias("weighted_degree")
        )

        # 2. Chạy Weighted PageRank tự cài đặt (đối chứng chéo bản PySpark với bản CSR NumPy)
        wpr_spark_df, spark_hist = run_weighted_pagerank_spark(
            vertices_df=graphs.vertices_df,
            edges_df=graphs.full_edges_df,
            reset_prob=self.graph_config.pagerank_reset_prob,
            max_iter=self.graph_config.pagerank_max_iter,
            tol=self.graph_config.pagerank_tol,
            checkpoint_interval=self.graph_config.pagerank_checkpoint_interval,
        )
        v_ids_list = [r["id"] for r in graphs.vertices_df.select("id").collect()]
        edges_for_csr = graphs.full_edges_df.select("src", "dst", "edge_weight").toPandas()
        wpr_csr_pdf, csr_hist = run_weighted_pagerank_csr(
            vertex_ids=v_ids_list,
            edges=edges_for_csr,
            reset_prob=self.graph_config.pagerank_reset_prob,
            max_iter=self.graph_config.pagerank_max_iter,
            tol=self.graph_config.pagerank_tol,
        )
        wpr_spark_pdf = wpr_spark_df.toPandas()
        merged_parity = wpr_spark_pdf.merge(
            wpr_csr_pdf, on="id", how="inner", suffixes=("_spark", "_csr")
        )
        final_l1_diff = float(
            (merged_parity["weighted_pagerank_spark"] - merged_parity["weighted_pagerank_csr"])
            .abs()
            .sum()
        )
        if final_l1_diff >= 1e-7:
            raise AssertionError(
                f"Weighted PageRank Spark vs CSR parity exceeded 1e-7: {final_l1_diff}"
            )
        logger.info("Weighted PageRank Spark vs CSR L1 parity diff = %.3e", final_l1_diff)

        conv_pdf = self._build_convergence_table(spark_hist, csr_hist, final_l1_diff)

        # 3. GraphFrames Unweighted PageRank (chuẩn hóa tổng về 1.0 để so sánh công bằng với bản có trọng số)
        gf_pr_raw = g_full.pageRank(
            resetProbability=self.graph_config.pagerank_reset_prob,
            maxIter=self.graph_config.pagerank_max_iter,
        ).vertices.select("id", F.col("pagerank").cast("double").alias("_gf_pr"))
        gf_pr_sum_row = gf_pr_raw.agg(F.sum("_gf_pr").alias("total_gf")).collect()[0]
        gf_pr_sum = max(float(gf_pr_sum_row["total_gf"] or 1.0), 1e-12)
        unweighted_pr_df = gf_pr_raw.select(
            "id",
            (F.col("_gf_pr") / F.lit(gf_pr_sum)).alias("unweighted_pagerank"),
        )

        # 4. GraphFrames Label Propagation (LPA) phát hiện cụm cộng đồng sản phẩm mua chung
        lpa_df = g_full.labelPropagation(maxIter=self.graph_config.lpa_max_iter).select(
            "id", F.col("label").cast("long").alias("community_id")
        )

        # Gộp tất cả chỉ số bậc, PageRank và mã cụm vào bảng sản phẩm
        vertex_metrics_spark = (
            graphs.vertices_df.join(in_deg, on="id", how="left")
            .join(out_deg, on="id", how="left")
            .join(w_deg, on="id", how="left")
            .join(wpr_spark_df, on="id", how="left")
            .join(unweighted_pr_df, on="id", how="left")
            .join(lpa_df, on="id", how="left")
            .fillna(
                {
                    "in_degree": 0,
                    "out_degree": 0,
                    "weighted_degree": 0.0,
                    "weighted_pagerank": 0.0,
                    "unweighted_pagerank": 0.0,
                    "community_id": -1,
                }
            )
        )

        vm_pdf = vertex_metrics_spark.toPandas().rename(columns={"id": "product_id"})
        vm_pdf["in_degree"] = vm_pdf["in_degree"].astype(int)
        vm_pdf["out_degree"] = vm_pdf["out_degree"].astype(int)
        vm_pdf["weighted_degree"] = vm_pdf["weighted_degree"].astype(float).round(2)
        vm_pdf["community_id"] = vm_pdf["community_id"].astype("int64")

        # Gom toàn bộ sản phẩm cô lập (bậc 0) về community_id = -1 để không lẫn vào các cụm thật
        isolated_mask = (vm_pdf["in_degree"] == 0) & (vm_pdf["out_degree"] == 0)
        vm_pdf.loc[isolated_mask, "community_id"] = -1

        # Xếp hạng Weighted vs Unweighted để tính rank_delta (> 0 nghĩa là tăng hạng khi xét trọng số)
        vm_pdf = vm_pdf.sort_values(
            ["unweighted_pagerank", "total_revenue", "product_id"],
            ascending=[False, False, True],
        ).reset_index(drop=True)
        vm_pdf["unweighted_rank"] = vm_pdf.index + 1

        vm_pdf = vm_pdf.sort_values(
            ["weighted_pagerank", "total_revenue", "product_id"],
            ascending=[False, False, True],
        ).reset_index(drop=True)
        vm_pdf["weighted_rank"] = vm_pdf.index + 1
        vm_pdf["rank_delta"] = vm_pdf["unweighted_rank"] - vm_pdf["weighted_rank"]

        # Tự động đặt tên cụm dễ đọc từ các từ khóa sản phẩm nổi bật nhất trong từng cụm
        comm_label_map, comm_keywords_map = self._build_community_labels(vm_pdf)
        vm_pdf["community_label"] = vm_pdf["community_id"].map(comm_label_map)

        # Đếm số cạnh nội cụm (hai đầu mút cùng thuộc một community_id khác -1)
        cid_map_df = graphs.vertices_df.sparkSession.createDataFrame(
            vm_pdf[["product_id", "community_id"]].rename(columns={"product_id": "id"})
        )
        edges_with_comm = (
            graphs.full_edges_df.select("src", "dst")
            .join(
                cid_map_df.select(F.col("id").alias("src"), F.col("community_id").alias("src_comm")),
                on="src",
            )
            .join(
                cid_map_df.select(F.col("id").alias("dst"), F.col("community_id").alias("dst_comm")),
                on="dst",
            )
            .filter((F.col("src_comm") == F.col("dst_comm")) & (F.col("src_comm") != -1))
            .groupBy(F.col("src_comm").alias("community_id"))
            .agg(F.count("*").cast("int").alias("edge_count"))
            .toPandas()
        )
        edge_count_map = edges_with_comm.set_index("community_id")["edge_count"].to_dict()

        comm_rows: list[dict[str, object]] = []
        for cid, grp in vm_pdf.groupby("community_id"):
            cid_int = int(cid)
            if cid_int == -1:
                continue
            top_anchor = grp.sort_values(["weighted_pagerank", "total_revenue"], ascending=False).iloc[0]
            comm_rows.append(
                {
                    "community_id": cid_int,
                    "community_label": comm_label_map[cid_int],
                    "product_count": int(len(grp)),
                    "edge_count": int(edge_count_map.get(cid_int, 0)),
                    "top_keywords": comm_keywords_map[cid_int],
                    "top_anchor_product_id": str(top_anchor["product_id"]),
                    "top_anchor_product_name": str(top_anchor["product_name"]),
                    "sum_weighted_pagerank": round(float(grp["weighted_pagerank"].sum()), 6),
                    "total_revenue": round(float(grp["total_revenue"].sum()), 2),
                }
            )
        comm_pdf = (
            pd.DataFrame(comm_rows)
            .sort_values(["product_count", "total_revenue"], ascending=False)
            .reset_index(drop=True)
        )

        # 5. Trích xuất top cạnh đồng mua trực tiếp và gợi ý bán chéo 2 bước (2-Hop Motif)
        top_edges_pdf = self._extract_top_edges(graphs)
        motifs_pdf = self._extract_motif_recommendations(
            g_backbone=g_backbone,
            full_edges_df=graphs.full_edges_df,
            wpr_df=wpr_spark_df,
            num_vertices=len(vm_pdf),
        )

        col_order_vm = [
            "product_id",
            "product_name",
            "unit_price",
            "total_orders",
            "total_quantity",
            "total_revenue",
            "in_degree",
            "out_degree",
            "weighted_degree",
            "weighted_pagerank",
            "unweighted_pagerank",
            "weighted_rank",
            "unweighted_rank",
            "rank_delta",
            "community_id",
            "community_label",
        ]
        vm_pdf = vm_pdf[col_order_vm]

        results = {
            "graph_product_metrics": vm_pdf,
            "pagerank_convergence": conv_pdf,
            "graph_communities": comm_pdf,
            "graph_top_edges": top_edges_pdf,
            "graph_motif_recommendations": motifs_pdf,
        }

        if persist_to_db:
            for table_name, pdf in results.items():
                self.db_client.write_dataframe(pdf, table_name, if_exists="replace")

        logger.info(
            "Graph Analytics complete | |V|=%d | Communities=%d | TopEdges=%d | MotifRecs=%d",
            len(vm_pdf),
            len(comm_pdf),
            len(top_edges_pdf),
            len(motifs_pdf),
        )
        return results

    @staticmethod
    def _build_convergence_table(
        spark_hist: list[dict[str, float | int]],
        csr_hist: list[dict[str, float | int]],
        final_l1_diff: float,
    ) -> pd.DataFrame:
        n_rows = max(len(spark_hist), len(csr_hist))
        rows: list[dict[str, object]] = []
        for idx in range(n_rows):
            s_row = spark_hist[idx] if idx < len(spark_hist) else spark_hist[-1]
            c_row = csr_hist[idx] if idx < len(csr_hist) else csr_hist[-1]
            rows.append(
                {
                    "iteration": int(s_row["iteration"]),
                    "l1_residual": float(s_row["l1_residual"]),
                    "csr_l1_residual": float(c_row["csr_l1_residual"]),
                    "total_mass": float(s_row["total_mass"]),
                    "spark_step_sec": round(float(s_row["spark_step_sec"]), 4),
                    "csr_step_sec": round(float(c_row["csr_step_sec"]), 6),
                    "spark_csr_l1_diff": final_l1_diff if idx == n_rows - 1 else 0.0,
                }
            )
        return pd.DataFrame(rows)

    def _build_community_labels(
        self, vm_pdf: pd.DataFrame
    ) -> tuple[dict[int, str], dict[int, str]]:
        """Đặt tên cụm theo top từ khóa có trọng số Weighted PageRank cao nhất trong tên sản phẩm."""
        connected = vm_pdf[vm_pdf["community_id"] != -1]
        comm_sizes = (
            connected.groupby("community_id")
            .size()
            .sort_values(ascending=False)
            .index.tolist()
        )
        label_map: dict[int, str] = {-1: "Sản phẩm Đơn lẻ (Bậc 0)"}
        keywords_map: dict[int, str] = {-1: "Isolated"}

        for rank, cid in enumerate(comm_sizes, start=1):
            sub = connected[connected["community_id"] == cid]
            kws = _extract_top_keywords(sub["product_name"], sub["weighted_pagerank"], top_n=3)
            kw_str = ", ".join(kws) if kws else "General Retail"
            short_title = " & ".join(kws[:2]) if kws else f"Group {cid}"
            label_map[int(cid)] = f"Cụm #{rank}: {short_title}"
            keywords_map[int(cid)] = kw_str
        return label_map, keywords_map

    def _extract_top_edges(self, graphs: BuiltCoPurchaseGraphs) -> pd.DataFrame:
        """Giữ top-K cạnh ra mạnh nhất mỗi sản phẩm kèm tên mô tả đầy đủ để phục vụ Ego-Network."""
        win = Window.partitionBy("src").orderBy(F.desc("edge_weight"), F.desc("co_purchase_count"))
        edges_k = (
            graphs.full_edges_df.withColumn("rn", F.row_number().over(win))
            .filter(F.col("rn") <= self.graph_config.top_edges_per_product_serving)
            .drop("rn")
        )
        v_meta = graphs.vertices_df.select("id", "product_name")
        enriched = (
            edges_k.join(
                v_meta.select(F.col("id").alias("src"), F.col("product_name").alias("src_name")),
                on="src",
                how="inner",
            )
            .join(
                v_meta.select(F.col("id").alias("dst"), F.col("product_name").alias("dst_name")),
                on="dst",
                how="inner",
            )
            .select(
                F.col("src").alias("src_product_id"),
                F.col("dst").alias("dst_product_id"),
                "src_name",
                "dst_name",
                "co_purchase_count",
                F.round("confidence", 4).alias("confidence"),
                F.round("lift", 4).alias("lift"),
                F.round("jaccard", 4).alias("jaccard"),
                F.round("edge_weight", 4).alias("edge_weight"),
            )
            .orderBy(F.desc("edge_weight"), F.desc("co_purchase_count"))
        )
        return enriched.toPandas()

    def _extract_motif_recommendations(
        self,
        g_backbone: object,
        full_edges_df: DataFrame,
        wpr_df: DataFrame,
        num_vertices: int,
    ) -> pd.DataFrame:
        """Chạy 2-Hop Motif trên Backbone rồi left_anti với full_edges_df để loại cả cạnh hạng 13..25."""
        motifs = (
            g_backbone.find("(a)-[e1]->(b); (b)-[e2]->(c); !(a)-[]->(c)")
            .filter(F.col("a.id") != F.col("c.id"))
            .join(
                full_edges_df.select(F.col("src").alias("a_id"), F.col("dst").alias("c_id")),
                (F.col("a.id") == F.col("a_id")) & (F.col("c.id") == F.col("c_id")),
                how="left_anti",
            )
        )

        scored = (
            motifs.join(
                wpr_df.select(
                    F.col("id").alias("c_id"),
                    F.col("weighted_pagerank").alias("target_weighted_pagerank"),
                ),
                F.col("c.id") == F.col("c_id"),
                how="left",
            )
            .fillna({"target_weighted_pagerank": 0.0})
            .withColumn(
                "cross_sell_score",
                F.round(
                    F.col("e1.confidence")
                    * F.col("e2.confidence")
                    * F.sqrt(F.col("e1.lift") * F.col("e2.lift"))
                    * (F.lit(1.0) + F.log1p(F.col("target_weighted_pagerank") * F.lit(float(max(num_vertices, 1))))),
                    5,
                ),
            )
        )

        ac_win = Window.partitionBy(F.col("a.id"), F.col("c.id")).orderBy(
            F.desc("cross_sell_score"), F.desc("e2.co_purchase_count")
        )
        best_bridges = scored.withColumn("bridge_rn", F.row_number().over(ac_win)).filter(
            F.col("bridge_rn") == 1
        )

        a_win = Window.partitionBy(F.col("a.id")).orderBy(F.desc("cross_sell_score"))
        top_recs = (
            best_bridges.withColumn("rec_rn", F.row_number().over(a_win))
            .filter(F.col("rec_rn") <= self.graph_config.top_motifs_per_product_serving)
            .select(
                F.col("a.id").alias("source_product_id"),
                F.col("a.product_name").alias("source_name"),
                F.col("b.id").alias("bridge_product_id"),
                F.col("b.product_name").alias("bridge_name"),
                F.col("c.id").alias("recommended_product_id"),
                F.col("c.product_name").alias("recommended_name"),
                F.round(F.col("c.unit_price"), 2).alias("recommended_price"),
                F.col("e1.co_purchase_count").alias("ab_count"),
                F.col("e2.co_purchase_count").alias("bc_count"),
                F.round(F.col("e1.lift"), 4).alias("ab_lift"),
                F.round(F.col("e2.lift"), 4).alias("bc_lift"),
                F.round(F.col("target_weighted_pagerank"), 6).alias("target_weighted_pagerank"),
                "cross_sell_score",
            )
            .orderBy(F.desc("cross_sell_score"))
        )
        return top_recs.toPandas()

    @staticmethod
    def _empty_outputs(vertices_df: DataFrame) -> dict[str, pd.DataFrame]:
        vm_pdf = vertices_df.toPandas().rename(columns={"id": "product_id"})
        if len(vm_pdf) > 0:
            vm_pdf["in_degree"] = 0
            vm_pdf["out_degree"] = 0
            vm_pdf["weighted_degree"] = 0.0
            vm_pdf["weighted_pagerank"] = 0.0
            vm_pdf["unweighted_pagerank"] = 0.0
            vm_pdf["weighted_rank"] = list(range(1, len(vm_pdf) + 1))
            vm_pdf["unweighted_rank"] = list(range(1, len(vm_pdf) + 1))
            vm_pdf["rank_delta"] = 0
            vm_pdf["community_id"] = -1
            vm_pdf["community_label"] = "Sản phẩm Đơn lẻ (Bậc 0)"
        else:
            vm_pdf = pd.DataFrame(
                columns=[
                    "product_id",
                    "product_name",
                    "unit_price",
                    "total_orders",
                    "total_quantity",
                    "total_revenue",
                    "in_degree",
                    "out_degree",
                    "weighted_degree",
                    "weighted_pagerank",
                    "unweighted_pagerank",
                    "weighted_rank",
                    "unweighted_rank",
                    "rank_delta",
                    "community_id",
                    "community_label",
                ]
            )
        return {
            "graph_product_metrics": vm_pdf,
            "pagerank_convergence": pd.DataFrame(
                columns=[
                    "iteration",
                    "l1_residual",
                    "csr_l1_residual",
                    "total_mass",
                    "spark_step_sec",
                    "csr_step_sec",
                    "spark_csr_l1_diff",
                ]
            ),
            "graph_communities": pd.DataFrame(
                columns=[
                    "community_id",
                    "community_label",
                    "product_count",
                    "edge_count",
                    "top_keywords",
                    "top_anchor_product_id",
                    "top_anchor_product_name",
                    "sum_weighted_pagerank",
                    "total_revenue",
                ]
            ),
            "graph_top_edges": pd.DataFrame(
                columns=[
                    "src_product_id",
                    "dst_product_id",
                    "src_name",
                    "dst_name",
                    "co_purchase_count",
                    "confidence",
                    "lift",
                    "jaccard",
                    "edge_weight",
                ]
            ),
            "graph_motif_recommendations": pd.DataFrame(
                columns=[
                    "source_product_id",
                    "source_name",
                    "bridge_product_id",
                    "bridge_name",
                    "recommended_product_id",
                    "recommended_name",
                    "recommended_price",
                    "ab_count",
                    "bc_count",
                    "ab_lift",
                    "bc_lift",
                    "target_weighted_pagerank",
                    "cross_sell_score",
                ]
            ),
        }
