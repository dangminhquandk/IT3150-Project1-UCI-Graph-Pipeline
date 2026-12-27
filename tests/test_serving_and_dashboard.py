"""Kiểm thử SQLite ServingDatabaseClient (14 bảng + PK) và backend FastAPI chỉ-đọc."""

from __future__ import annotations

import hashlib
import sqlite3

import pandas as pd
from fastapi.testclient import TestClient

from src.dashboard.api import create_app
from src.serving.db_client import ServingDatabaseClient


def _seed_minimal_serving_db(db: ServingDatabaseClient) -> None:
    db.reset_database()
    db.write_dataframe(
        pd.DataFrame(
            [
                {
                    "step_order": 1,
                    "check_name": "Sample Veracity Check",
                    "raw_records_count": 1000,
                    "affected_records": 25,
                    "retained_records": 975,
                    "rate_pct": 2.5,
                    "resolution_method": "Filtered",
                }
            ]
        ),
        "data_quality_report",
    )
    db.write_dataframe(
        pd.DataFrame(
            [
                {
                    "storage_layer": "1. Raw CSV Layer",
                    "format_name": "CSV",
                    "compression_codec": "None",
                    "partition_strategy": "Flat",
                    "row_count": 1000,
                    "total_size_mb": 10.0,
                    "compression_ratio": 1.0,
                    "file_count": 1,
                    "avg_file_size_mb": 10.0,
                    "notes": "Raw",
                },
                {
                    "storage_layer": "3. Partitioned Parquet Layer",
                    "format_name": "Parquet",
                    "compression_codec": "SNAPPY",
                    "partition_strategy": "Hive",
                    "row_count": 975,
                    "total_size_mb": 2.5,
                    "compression_ratio": 4.0,
                    "file_count": 2,
                    "avg_file_size_mb": 1.25,
                    "notes": "Partitioned",
                },
            ]
        ),
        "storage_comparison",
    )
    db.write_dataframe(
        pd.DataFrame(
            [
                {
                    "year": 2011,
                    "month": 11,
                    "year_month": "2011-11",
                    "completed_invoices": 120,
                    "cancelled_invoices": 5,
                    "total_units_sold": 1400,
                    "gross_revenue": 18500.0,
                    "cancelled_value": 240.0,
                    "avg_order_value": 154.17,
                    "unique_customers": 85,
                }
            ]
        ),
        "batch_monthly_revenue",
    )
    db.write_dataframe(
        pd.DataFrame(
            [
                {
                    "stock_code": "22423",
                    "description": "REGENCY CAKESTAND 3 TIER",
                    "unit_price": 12.75,
                    "invoice_count": 50,
                    "total_quantity": 200,
                    "total_revenue": 2550.0,
                }
            ]
        ),
        "batch_top_products",
    )
    db.write_dataframe(
        pd.DataFrame(
            [
                {
                    "country": "United Kingdom",
                    "completed_invoices": 110,
                    "cancelled_invoices": 4,
                    "unique_customers": 80,
                    "total_quantity": 1300,
                    "total_revenue": 17000.0,
                    "revenue_share_pct": 91.89,
                }
            ]
        ),
        "batch_country_summary",
    )
    db.write_dataframe(
        pd.DataFrame(
            [
                {
                    "segment_id": 1,
                    "segment_name": "Champions",
                    "customer_count": 20,
                    "avg_recency_days": 5.0,
                    "avg_frequency_orders": 8.0,
                    "avg_monetary_spend": 600.0,
                    "total_revenue": 12000.0,
                    "share_of_revenue_pct": 64.86,
                }
            ]
        ),
        "batch_rfm_segments",
    )
    db.write_dataframe(
        pd.DataFrame(
            [
                {
                    "product_id": "22423",
                    "product_name": "REGENCY CAKESTAND 3 TIER",
                    "unit_price": 12.75,
                    "total_orders": 50,
                    "total_quantity": 200,
                    "total_revenue": 2550.0,
                    "in_degree": 2,
                    "out_degree": 2,
                    "weighted_degree": 18.5,
                    "weighted_pagerank": 0.45,
                    "unweighted_pagerank": 0.40,
                    "weighted_rank": 1,
                    "unweighted_rank": 1,
                    "rank_delta": 0,
                    "community_id": 1,
                    "community_label": "Cụm #1: Regency & Teacup",
                },
                {
                    "product_id": "22697",
                    "product_name": "GREEN REGENCY TEACUP AND SAUCER",
                    "unit_price": 2.95,
                    "total_orders": 40,
                    "total_quantity": 180,
                    "total_revenue": 531.0,
                    "in_degree": 1,
                    "out_degree": 1,
                    "weighted_degree": 9.2,
                    "weighted_pagerank": 0.30,
                    "unweighted_pagerank": 0.32,
                    "weighted_rank": 2,
                    "unweighted_rank": 2,
                    "rank_delta": 0,
                    "community_id": 1,
                    "community_label": "Cụm #1: Regency & Teacup",
                },
                {
                    "product_id": "22699",
                    "product_name": "ROSES REGENCY TEACUP AND SAUCER",
                    "unit_price": 2.95,
                    "total_orders": 35,
                    "total_quantity": 160,
                    "total_revenue": 472.0,
                    "in_degree": 1,
                    "out_degree": 1,
                    "weighted_degree": 8.0,
                    "weighted_pagerank": 0.25,
                    "unweighted_pagerank": 0.28,
                    "weighted_rank": 3,
                    "unweighted_rank": 3,
                    "rank_delta": 0,
                    "community_id": 1,
                    "community_label": "Cụm #1: Regency & Teacup",
                },
            ]
        ),
        "graph_product_metrics",
    )
    db.write_dataframe(
        pd.DataFrame(
            [
                {
                    "iteration": 1,
                    "l1_residual": 0.12,
                    "csr_l1_residual": 0.12,
                    "total_mass": 1.0,
                    "spark_step_sec": 0.25,
                    "csr_step_sec": 0.0002,
                    "spark_csr_l1_diff": 0.0,
                },
                {
                    "iteration": 2,
                    "l1_residual": 0.02,
                    "csr_l1_residual": 0.02,
                    "total_mass": 1.0,
                    "spark_step_sec": 0.22,
                    "csr_step_sec": 0.0001,
                    "spark_csr_l1_diff": 1e-10,
                },
            ]
        ),
        "pagerank_convergence",
    )
    db.write_dataframe(
        pd.DataFrame(
            [
                {
                    "community_id": 1,
                    "community_label": "Cụm #1: Regency & Teacup",
                    "product_count": 3,
                    "edge_count": 4,
                    "top_keywords": "Regency, Teacup, Cakestand",
                    "top_anchor_product_id": "22423",
                    "top_anchor_product_name": "REGENCY CAKESTAND 3 TIER",
                    "sum_weighted_pagerank": 1.0,
                    "total_revenue": 3553.0,
                }
            ]
        ),
        "graph_communities",
    )
    db.write_dataframe(
        pd.DataFrame(
            [
                {
                    "src_product_id": "22423",
                    "dst_product_id": "22697",
                    "src_name": "REGENCY CAKESTAND 3 TIER",
                    "dst_name": "GREEN REGENCY TEACUP AND SAUCER",
                    "co_purchase_count": 15,
                    "confidence": 0.30,
                    "lift": 2.4,
                    "jaccard": 0.20,
                    "edge_weight": 18.35,
                }
            ]
        ),
        "graph_top_edges",
    )
    db.write_dataframe(
        pd.DataFrame(
            [
                {
                    "source_product_id": "22423",
                    "source_name": "REGENCY CAKESTAND 3 TIER",
                    "bridge_product_id": "22697",
                    "bridge_name": "GREEN REGENCY TEACUP AND SAUCER",
                    "recommended_product_id": "22699",
                    "recommended_name": "ROSES REGENCY TEACUP AND SAUCER",
                    "recommended_price": 2.95,
                    "ab_count": 15,
                    "bc_count": 18,
                    "ab_lift": 2.4,
                    "bc_lift": 3.1,
                    "target_weighted_pagerank": 0.25,
                    "cross_sell_score": 0.85,
                }
            ]
        ),
        "graph_motif_recommendations",
    )
    db.write_dataframe(
        pd.DataFrame(
            [
                {
                    "query_id": "Q1",
                    "query_name": "Filter",
                    "query_complexity": "Simple",
                    "storage_architecture": "1. Raw CSV",
                    "execution_time_sec": 1.0,
                    "bytes_read_mb": 10.0,
                    "rows_scanned": 1000,
                    "ram_usage_mb": 120.0,
                    "speedup_vs_csv": 1.0,
                    "io_reduction_pct": 0.0,
                    "predicate_pushdown_active": 0,
                    "partition_pruning_active": 0,
                }
            ]
        ),
        "benchmark_results",
    )
    db.write_dataframe(
        pd.DataFrame(
            [
                {
                    "engine_config": "Cached MEMORY_AND_DISK (8 Partitions)",
                    "partitions": 8,
                    "cache_enabled": 1,
                    "num_transactions": 900,
                    "num_baskets": 120,
                    "num_vertices": 3,
                    "num_edges": 4,
                    "graph_build_sec": 1.5,
                    "gf_pagerank_sec": 1.2,
                    "weighted_pagerank_sec": 1.1,
                    "lpa_sec": 0.8,
                    "motif_sec": 1.4,
                    "total_time_sec": 6.0,
                    "peak_ram_mb": 420.0,
                    "notes": "Optimal",
                }
            ]
        ),
        "graph_benchmark_results",
    )
    db.write_dataframe(
        pd.DataFrame(
            [
                {
                    "scale_label": "250K",
                    "target_rows": 250000,
                    "engine_name": "Single-Thread Python (Pandas + CSR)",
                    "clean_completed_rows": 200000,
                    "num_baskets": 9000,
                    "num_vertices": 3000,
                    "num_edges": 15000,
                    "etl_and_build_sec": 0.8,
                    "pagerank_sec": 0.02,
                    "total_time_sec": 0.82,
                    "peak_ram_mb": 220.0,
                    "growth_vs_250k": 1.0,
                },
                {
                    "scale_label": "250K",
                    "target_rows": 250000,
                    "engine_name": "Distributed PySpark (8 Partitions + Cache)",
                    "clean_completed_rows": 200000,
                    "num_baskets": 9000,
                    "num_vertices": 3000,
                    "num_edges": 15000,
                    "etl_and_build_sec": 4.2,
                    "pagerank_sec": 1.1,
                    "total_time_sec": 5.3,
                    "peak_ram_mb": 600.0,
                    "growth_vs_250k": 1.0,
                },
            ]
        ),
        "scaling_benchmark_results",
    )


def test_sqlite_serving_client_schema_and_roundtrip(temp_db_client: ServingDatabaseClient) -> None:
    """Kiểm tra khởi tạo đủ 14 bảng SQLite, đọc/ghi DataFrame và bảo toàn PRIMARY KEY."""
    _seed_minimal_serving_db(temp_db_client)
    tables_df = temp_db_client.query_df(
        "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"
    )
    names = set(tables_df["name"])
    expected = {
        "data_quality_report",
        "storage_comparison",
        "batch_monthly_revenue",
        "batch_top_products",
        "batch_country_summary",
        "batch_rfm_segments",
        "graph_product_metrics",
        "pagerank_convergence",
        "graph_communities",
        "graph_top_edges",
        "graph_motif_recommendations",
        "benchmark_results",
        "graph_benchmark_results",
        "scaling_benchmark_results",
    }
    assert expected.issubset(names)
    assert len(temp_db_client.read_table("graph_product_metrics")) == 3

    # Xác nhận write_dataframe(..., if_exists="replace") vẫn giữ nguyên PRIMARY KEY của init.sql
    with sqlite3.connect(temp_db_client.sqlite_path) as conn:
        for tbl, expected_pk in [
            ("graph_product_metrics", ["product_id"]),
            ("benchmark_results", ["query_id", "storage_architecture"]),
            ("data_quality_report", ["step_order"]),
        ]:
            pk_cols = [
                row[1]
                for row in sorted(
                    (r for r in conn.execute(f'PRAGMA table_info("{tbl}")') if r[5] > 0),
                    key=lambda r: r[5],
                )
            ]
            assert pk_cols == expected_pk, f"{tbl} PK mismatch: {pk_cols} vs {expected_pk}"


def test_fastapi_endpoints_and_readonly_invariant(
    temp_db_client: ServingDatabaseClient, monkeypatch
) -> None:
    """Toàn bộ API FastAPI phải trả JSON hợp lệ và tuyệt đối không làm thay đổi hash tệp SQLite."""
    _seed_minimal_serving_db(temp_db_client)
    monkeypatch.setenv("SERVING_DB_PATH", str(temp_db_client.sqlite_path))
    before_hash = hashlib.sha256(temp_db_client.sqlite_path.read_bytes()).hexdigest()

    client = TestClient(create_app())

    r_health = client.get("/api/health")
    assert r_health.status_code == 200
    assert r_health.json()["tables"] == 14
    assert r_health.json()["sku_count"] == 3

    r_ov = client.get("/api/overview")
    assert r_ov.status_code == 200
    ov = r_ov.json()
    assert ov["kpis"]["raw_rows"] == 1000
    assert ov["kpis"]["clean_rows"] == 975
    assert len(ov["data_quality_report"]) == 1
    assert len(ov["storage_comparison"]) == 2

    r_batch = client.get("/api/batch")
    assert r_batch.status_code == 200
    assert r_batch.json()["summary"]["peak_month"] == "2011-11"
    assert len(r_batch.json()["rfm_segments"]) == 1

    r_graph = client.get("/api/graph/summary")
    assert r_graph.status_code == 200
    assert r_graph.json()["product_count"] == 3
    assert len(r_graph.json()["convergence"]) == 2

    r_bench = client.get("/api/benchmarks")
    assert r_bench.status_code == 200
    assert len(r_bench.json()["sql_storage"]) == 1
    assert len(r_bench.json()["spark_tuning"]) == 1
    assert len(r_bench.json()["scaling"]) == 2

    after_hash = hashlib.sha256(temp_db_client.sqlite_path.read_bytes()).hexdigest()
    assert after_hash == before_hash


def test_fastapi_ego_graph_search_and_spa_route(
    temp_db_client: ServingDatabaseClient, monkeypatch
) -> None:
    """Kiểm tra Ego-Network, tìm kiếm SKU, chặn lỗi 404 và phục vụ trang chủ SPA tĩnh."""
    _seed_minimal_serving_db(temp_db_client)
    monkeypatch.setenv("SERVING_DB_PATH", str(temp_db_client.sqlite_path))
    client = TestClient(create_app())

    r_ego = client.get("/api/graph/ego/22423")
    assert r_ego.status_code == 200
    ego = r_ego.json()
    assert ego["anchor"]["product_id"] == "22423"
    assert len(ego["direct_edges"]) == 1
    assert len(ego["motif_recommendations"]) == 1
    assert ego["motif_recommendations"][0]["recommended_product_id"] == "22699"

    r_missing = client.get("/api/graph/ego/DOES_NOT_EXIST")
    assert r_missing.status_code == 404

    r_search = client.get("/api/products/search?q=22423")
    assert r_search.status_code == 200
    assert r_search.json()["results"][0]["product_id"] == "22423"

    r_api_404 = client.get("/api/unknown-route")
    assert r_api_404.status_code == 404

    r_root = client.get("/")
    assert r_root.status_code == 200
    assert "text/html" in r_root.headers["content-type"]
