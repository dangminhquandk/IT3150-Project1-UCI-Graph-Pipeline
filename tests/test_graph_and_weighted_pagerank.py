"""Kiểm thử đơn vị, khớp số học Spark vs CSR, biên suy biến và tích hợp GraphFrames."""

from __future__ import annotations

import pandas as pd
from pyspark.sql import SparkSession

from src.analytics.graph_analytics import ProductGraphAnalyzer
from src.analytics.weighted_pagerank import (
    run_weighted_pagerank_csr,
    run_weighted_pagerank_spark,
)
from src.config import GraphAnalyticsConfig, LakehouseConfig
from src.pipeline.graph_builder import CoPurchaseGraphBuilder
from src.serving.db_client import ServingDatabaseClient


def _make_catalog(spark: SparkSession):
    pdf = pd.DataFrame(
        [
            ("P1", "REGENCY CAKESTAND", 12.75),
            ("P2", "REGENCY TEACUP AND SAUCER", 2.95),
            ("P3", "JUMBO BAG RED RETROSPOT", 1.95),
            ("P4", "LUNCH BAG RED RETROSPOT", 1.65),
            ("P5", "ISOLATED LANTERN", 4.50),
        ],
        columns=["StockCode", "Description", "Unit_Price"],
    )
    return spark.createDataFrame(pdf)


def test_degenerate_empty_and_single_item_baskets(
    spark_session: SparkSession,
    temp_lakehouse: LakehouseConfig,
    temp_db_client: ServingDatabaseClient,
) -> None:
    """Giao dịch rỗng (N=0) và giỏ chỉ có 1 sản phẩm (|E|=0) không được gây lỗi sập pipeline."""
    prod_df = _make_catalog(spark_session)
    builder = CoPurchaseGraphBuilder(
        lakehouse_config=temp_lakehouse,
        graph_config=GraphAnalyticsConfig(min_co_purchase_support=1, min_lift=1.0),
    )
    analyzer = ProductGraphAnalyzer(db_client=temp_db_client)

    empty_tx = spark_session.createDataFrame(
        [],
        "Invoice STRING, StockCode STRING, Quantity LONG, Line_Total DOUBLE, Order_Status STRING",
    )
    g_empty = builder.build_from_dataframes(empty_tx, prod_df, cache_graphs=False)
    assert g_empty.full_edges_df.count() == 0
    res_empty = analyzer.run_analytics(g_empty, persist_to_db=True)
    assert len(res_empty["graph_product_metrics"]) == 5
    assert len(res_empty["graph_motif_recommendations"]) == 0

    single_tx = spark_session.createDataFrame(
        [("I1", "P1", 1, 12.75, "Completed"), ("I2", "P2", 1, 2.95, "Completed")],
        ["Invoice", "StockCode", "Quantity", "Line_Total", "Order_Status"],
    )
    g_single = builder.build_from_dataframes(single_tx, prod_df, cache_graphs=False)
    assert g_single.full_edges_df.count() == 0


def test_wholesale_basket_filter_and_vertex_closure(
    spark_session: SparkSession,
    temp_lakehouse: LakehouseConfig,
) -> None:
    """Đơn vượt quá max_basket_size, đơn hủy và mã SKU ngoài danh mục phải bị loại sạch."""
    prod_df = _make_catalog(spark_session)
    rows = [
        # Giỏ 2 món hợp lệ (P1 + P2) lặp lại 3 lần
        ("I1", "P1", 1, 12.75, "Completed"),
        ("I1", "P2", 1, 2.95, "Completed"),
        ("I2", "P1", 1, 12.75, "Completed"),
        ("I2", "P2", 1, 2.95, "Completed"),
        ("I3", "P1", 1, 12.75, "Completed"),
        ("I3", "P2", 1, 2.95, "Completed"),
        # Giỏ bán buôn ngoại lai (4 món > max_basket_size=3) -> phải bị loại
        ("I_WHOLESALE", "P1", 10, 127.5, "Completed"),
        ("I_WHOLESALE", "P3", 10, 19.5, "Completed"),
        ("I_WHOLESALE", "P4", 10, 16.5, "Completed"),
        ("I_WHOLESALE", "P5", 10, 45.0, "Completed"),
        # Thêm giỏ lẻ chỉ có P5 để kéo lift(P1, P2) > 1.1
        ("I_S1", "P5", 1, 4.5, "Completed"),
        ("I_S2", "P5", 1, 4.5, "Completed"),
        # Mã ngoài danh mục và đơn hủy 'C...' -> phải bị loại
        ("I_BAD", "P1", 1, 12.75, "Completed"),
        ("I_BAD", "P_UNKNOWN", 1, 9.99, "Completed"),
        ("C_RET", "P3", -1, -1.95, "Cancelled"),
        ("C_RET", "P4", -1, -1.65, "Cancelled"),
    ]
    tx_df = spark_session.createDataFrame(
        rows, ["Invoice", "StockCode", "Quantity", "Line_Total", "Order_Status"]
    )
    cfg = GraphAnalyticsConfig(
        min_basket_size=2,
        max_basket_size=3,
        min_co_purchase_support=1,
        min_lift=1.0,
    )
    built = CoPurchaseGraphBuilder(temp_lakehouse, cfg).build_from_dataframes(
        tx_df, prod_df, cache_graphs=False
    )
    v_ids = {r["id"] for r in built.vertices_df.select("id").collect()}
    edge_pairs = {(r["src"], r["dst"]) for r in built.full_edges_df.select("src", "dst").collect()}
    assert edge_pairs == {("P1", "P2"), ("P2", "P1")}
    for u, v in edge_pairs:
        assert u != v and u in v_ids and v in v_ids


def test_weighted_pagerank_csr_mass_conservation_with_dangling_nodes() -> None:
    """Weighted PageRank CSR phải bảo toàn tổng xác suất = 1.0 ngay cả khi có đỉnh treo."""
    vertices = ["A", "B", "C", "D_SINK", "E_ISOLATED"]
    edges = [
        ("A", "B", 10.0),
        ("A", "C", 2.0),
        ("B", "C", 5.0),
        ("C", "D_SINK", 4.0),  # D_SINK has out-degree 0
    ]
    scores_pdf, hist = run_weighted_pagerank_csr(
        vertex_ids=vertices,
        edges=edges,
        reset_prob=0.15,
        max_iter=30,
        tol=1e-9,
    )
    assert len(scores_pdf) == 5
    assert abs(float(scores_pdf["weighted_pagerank"].sum()) - 1.0) < 1e-9
    assert (scores_pdf["weighted_pagerank"] > 0.0).all()
    for row in hist:
        assert abs(float(row["total_mass"]) - 1.0) < 1e-11


def test_weighted_pagerank_l1_convergence_monotonic() -> None:
    """Sai số dư L1 của Weighted PageRank phải giảm hội tụ dưới ngưỡng tol trên đồ thị liên thông mạnh."""
    vertices = ["A", "B", "C", "D"]
    edges = [
        ("A", "B", 8.0),
        ("B", "C", 5.0),
        ("C", "A", 3.0),
        ("C", "D", 1.0),
        ("D", "A", 2.0),
    ]
    _, hist = run_weighted_pagerank_csr(
        vertex_ids=vertices, edges=edges, reset_prob=0.15, max_iter=100, tol=1e-8
    )
    assert hist[-1]["csr_l1_residual"] < 1e-8
    assert hist[-1]["csr_l1_residual"] < hist[0]["csr_l1_residual"]


def test_weighted_pagerank_spark_vs_csr_numerical_parity(spark_session: SparkSession) -> None:
    """Bản cài PySpark và bản cài CSR của Weighted PageRank phải khớp nhau với sai số L1 < 1e-7."""
    vertices = ["P1", "P2", "P3", "P4", "P5_SINK", "P6_ISOLATED"]
    edges_data = [
        ("P1", "P2", 12.5),
        ("P1", "P3", 2.5),
        ("P2", "P1", 8.0),
        ("P2", "P4", 4.0),
        ("P3", "P4", 6.0),
        ("P4", "P1", 3.0),
        ("P4", "P5_SINK", 9.0),
    ]
    v_df = spark_session.createDataFrame([(v,) for v in vertices], ["id"])
    e_df = spark_session.createDataFrame(edges_data, ["src", "dst", "edge_weight"])

    spark_pr_df, spark_hist = run_weighted_pagerank_spark(
        vertices_df=v_df,
        edges_df=e_df,
        reset_prob=0.15,
        max_iter=20,
        tol=1e-9,
        checkpoint_interval=5,
    )
    csr_pr_pdf, _ = run_weighted_pagerank_csr(
        vertex_ids=vertices,
        edges=edges_data,
        reset_prob=0.15,
        max_iter=20,
        tol=1e-9,
    )
    merged = spark_pr_df.toPandas().merge(csr_pr_pdf, on="id", suffixes=("_sp", "_csr"))
    l1_diff = float((merged["weighted_pagerank_sp"] - merged["weighted_pagerank_csr"]).abs().sum())
    assert l1_diff < 1e-7
    assert abs(float(spark_hist[-1]["total_mass"]) - 1.0) < 1e-9


def test_graphframes_pagerank_lpa_and_2hop_motif(
    spark_session: SparkSession,
    temp_lakehouse: LakehouseConfig,
    temp_db_client: ServingDatabaseClient,
) -> None:
    """Kiểm tra toàn trình bộ phân tích: Weighted PR, Unweighted PR, nhãn LPA và Motif P1->P2->P3."""
    prod_df = _make_catalog(spark_session)
    rows = []
    for i in range(1, 5):
        rows.append((f"I_AB_{i}", "P1", 1, 12.75, "Completed"))
        rows.append((f"I_AB_{i}", "P2", 1, 2.95, "Completed"))
    for i in range(1, 5):
        rows.append((f"I_BC_{i}", "P2", 1, 2.95, "Completed"))
        rows.append((f"I_BC_{i}", "P3", 1, 1.95, "Completed"))
    for i in range(1, 4):
        rows.append((f"I_CD_{i}", "P3", 1, 1.95, "Completed"))
        rows.append((f"I_CD_{i}", "P4", 1, 1.65, "Completed"))
    for i in range(1, 12):
        rows.append((f"I_EXTRA_{i}", "P4", 1, 1.65, "Completed"))
        rows.append((f"I_EXTRA_{i}", "P5", 1, 4.50, "Completed"))

    tx_df = spark_session.createDataFrame(
        rows, ["Invoice", "StockCode", "Quantity", "Line_Total", "Order_Status"]
    )
    cfg = GraphAnalyticsConfig(
        min_basket_size=2,
        max_basket_size=80,
        min_co_purchase_support=3,
        min_lift=1.05,
        full_top_k_neighbors=10,
        backbone_top_k=10,
        pagerank_max_iter=10,
        lpa_max_iter=6,
    )
    built = CoPurchaseGraphBuilder(temp_lakehouse, cfg).build_from_dataframes(
        tx_df, prod_df, cache_graphs=True, save_parquet=False
    )
    res = ProductGraphAnalyzer(cfg, temp_db_client).run_analytics(built, persist_to_db=True)

    vm = res["graph_product_metrics"]
    conv = res["pagerank_convergence"]
    motifs = res["graph_motif_recommendations"]

    assert abs(float(vm["weighted_pagerank"].sum()) - 1.0) < 1e-7
    assert abs(float(vm["unweighted_pagerank"].sum()) - 1.0) < 1e-7
    assert float(conv["spark_csr_l1_diff"].iloc[-1]) < 1e-7
    assert not res["graph_communities"].empty

    p1_recs = motifs[motifs["source_product_id"] == "P1"]
    assert "P3" in set(p1_recs["recommended_product_id"])
    assert "P2" in set(p1_recs[p1_recs["recommended_product_id"] == "P3"]["bridge_product_id"])


def test_weighted_edge_ranking_differs_from_unweighted(spark_session: SparkSession) -> None:
    """Cạnh có trọng số mạnh hơn phải đẩy hạng đỉnh đích cao hơn so với PageRank không trọng số."""
    vertices = ["HUB1", "HUB2", "TARGET_HIGH_W", "TARGET_LOW_W"]
    edges = [
        ("HUB1", "TARGET_HIGH_W", 500.0),
        ("HUB1", "TARGET_LOW_W", 1.0),
        ("HUB2", "TARGET_HIGH_W", 500.0),
        ("HUB2", "TARGET_LOW_W", 1.0),
        ("TARGET_HIGH_W", "HUB1", 10.0),
        ("TARGET_LOW_W", "HUB2", 10.0),
    ]
    v_df = spark_session.createDataFrame([(v,) for v in vertices], ["id"])
    e_df = spark_session.createDataFrame(edges, ["src", "dst", "edge_weight"])

    wpr_df, _ = run_weighted_pagerank_spark(v_df, e_df, max_iter=15, tol=1e-8)
    scores = wpr_df.toPandas().set_index("id")["weighted_pagerank"].to_dict()
    assert scores["TARGET_HIGH_W"] > scores["TARGET_LOW_W"] * 3.0
