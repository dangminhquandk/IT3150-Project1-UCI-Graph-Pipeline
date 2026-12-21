"""Read-only FastAPI Serving Layer API & SPA host for IT3150 Project 1.

Reads strictly in read-only SQLite URI mode (`?mode=ro`) from `data/serving_layer.db`
(overridable via `SERVING_DB_PATH` for isolated tests) so the golden database can never
be mutated by demo traffic. When `src/dashboard/web/dist` exists, serves the built
React + Tailwind frontend on the same origin for single-command offline defense demos:

    .venv/bin/uvicorn src.dashboard.api:app --host 127.0.0.1 --port 8000
"""

from __future__ import annotations

import os
import sqlite3
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from src.config import DB_CONFIG

WEB_DIST_DIR = Path(__file__).resolve().parent / "web" / "dist"

EXPECTED_TABLES = (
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
)


def _resolve_db_path() -> Path:
    override = os.getenv("SERVING_DB_PATH")
    return Path(override) if override else DB_CONFIG.sqlite_path


def _connect_ro() -> sqlite3.Connection:
    db_path = _resolve_db_path()
    if not db_path.exists():
        raise HTTPException(
            status_code=503,
            detail=f"Serving database not found at {db_path}. Run scripts/run_pipeline.py first.",
        )
    conn = sqlite3.connect(f"file:{db_path.resolve()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    return conn


def _fetch_all(conn: sqlite3.Connection, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    cur = conn.execute(sql, params)
    return [dict(row) for row in cur.fetchall()]


def _fetch_one(conn: sqlite3.Connection, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
    cur = conn.execute(sql, params)
    row = cur.fetchone()
    return dict(row) if row is not None else None


def _table_exists(conn: sqlite3.Connection, table_name: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
        (table_name,),
    ).fetchone()
    return row is not None


def create_app() -> FastAPI:
    app = FastAPI(
        title="IT3150 Project 1 — UCI Retail Lakehouse & Graph API",
        version="2.0.0",
        docs_url="/api/docs",
        redoc_url=None,
    )

    @app.get("/api/health")
    def health() -> dict[str, Any]:
        db_path = _resolve_db_path()
        with _connect_ro() as conn:
            existing = {
                r["name"]
                for r in _fetch_all(conn, "SELECT name FROM sqlite_master WHERE type='table'")
            }
            present_count = sum(1 for t in EXPECTED_TABLES if t in existing)
            sku_row = (
                _fetch_one(conn, "SELECT COUNT(*) AS c FROM graph_product_metrics")
                if "graph_product_metrics" in existing
                else {"c": 0}
            )
            return {
                "status": "ok",
                "backend": f"SQLite 3 ({db_path.name}, read-only)",
                "tables": present_count,
                "sku_count": int(sku_row["c"]) if sku_row else 0,
            }

    @app.get("/api/overview")
    def get_overview() -> dict[str, Any]:
        with _connect_ro() as conn:
            dq = _fetch_all(conn, "SELECT * FROM data_quality_report ORDER BY step_order ASC")
            sc = _fetch_all(conn, "SELECT * FROM storage_comparison")
            monthly = _fetch_all(conn, "SELECT gross_revenue, completed_invoices, cancelled_invoices FROM batch_monthly_revenue")
            conv_last = _fetch_one(
                conn,
                "SELECT total_mass, spark_csr_l1_diff FROM pagerank_convergence ORDER BY iteration DESC LIMIT 1",
            )
            sku_row = _fetch_one(conn, "SELECT COUNT(*) AS c FROM graph_product_metrics")
            comm_row = _fetch_one(conn, "SELECT COUNT(*) AS c FROM graph_communities")
            motif_row = _fetch_one(conn, "SELECT COUNT(*) AS c FROM graph_motif_recommendations")

            raw_rows = int(dq[0]["raw_records_count"]) if dq else 0
            clean_rows = int(dq[-1]["retained_records"]) if dq else 0
            total_revenue = round(sum(float(r["gross_revenue"] or 0.0) for r in monthly), 2)
            completed_invoices = sum(int(r["completed_invoices"] or 0) for r in monthly)
            cancelled_invoices = sum(int(r["cancelled_invoices"] or 0) for r in monthly)

            raw_mb = 0.0
            refined_mb = 0.0
            refined_ratio = 0.0
            part_mb = 0.0
            part_ratio = 0.0
            for item in sc:
                layer = str(item.get("storage_layer", ""))
                if "Raw CSV" in layer:
                    raw_mb = float(item["total_size_mb"])
                elif "Refined" in layer:
                    refined_mb = float(item["total_size_mb"])
                    refined_ratio = float(item["compression_ratio"])
                elif "Partitioned" in layer:
                    part_mb = float(item["total_size_mb"])
                    part_ratio = float(item["compression_ratio"])

            return {
                "kpis": {
                    "raw_rows": raw_rows,
                    "clean_rows": clean_rows,
                    "sku_count": int(sku_row["c"]) if sku_row else 0,
                    "total_revenue": total_revenue,
                    "completed_invoices": completed_invoices,
                    "cancelled_invoices": cancelled_invoices,
                    "raw_size_mb": round(raw_mb, 2),
                    "refined_size_mb": round(refined_mb, 2),
                    "refined_ratio": round(refined_ratio, 2),
                    "partitioned_size_mb": round(part_mb, 2),
                    "partitioned_ratio": round(part_ratio, 2),
                    "partition_overhead_mb": round(max(0.0, part_mb - refined_mb), 2),
                    "lpa_clusters": int(comm_row["c"]) if comm_row else 0,
                    "motif_count": int(motif_row["c"]) if motif_row else 0,
                    "total_mass": float(conv_last["total_mass"]) if conv_last else 0.0,
                    "spark_csr_l1_diff": float(conv_last["spark_csr_l1_diff"]) if conv_last else 0.0,
                },
                "data_quality_report": dq,
                "storage_comparison": sc,
            }

    @app.get("/api/batch")
    def get_batch() -> dict[str, Any]:
        with _connect_ro() as conn:
            monthly = _fetch_all(conn, "SELECT * FROM batch_monthly_revenue ORDER BY year ASC, month ASC")
            top_products = _fetch_all(conn, "SELECT * FROM batch_top_products ORDER BY total_revenue DESC")
            countries = _fetch_all(conn, "SELECT * FROM batch_country_summary ORDER BY total_revenue DESC")
            rfm = _fetch_all(conn, "SELECT * FROM batch_rfm_segments ORDER BY segment_id ASC")

            total_rev = round(sum(float(r["gross_revenue"] or 0.0) for r in monthly), 2)
            completed = sum(int(r["completed_invoices"] or 0) for r in monthly)
            cancelled = sum(int(r["cancelled_invoices"] or 0) for r in monthly)
            cancelled_value = round(sum(float(r["cancelled_value"] or 0.0) for r in monthly), 2)
            peak_row = max(monthly, key=lambda r: float(r["gross_revenue"] or 0.0), default=None)
            uk_row = next((c for c in countries if c.get("country") == "United Kingdom"), None)
            total_rfm_customers = sum(int(r["customer_count"] or 0) for r in rfm)
            champ_row = next((r for r in rfm if str(r.get("segment_name", "")).lower().startswith("champ")), None)
            champ_cust_share = (
                round(int(champ_row["customer_count"]) * 100.0 / total_rfm_customers, 1)
                if champ_row and total_rfm_customers > 0
                else 0.0
            )
            champ_rev_share = float(champ_row["share_of_revenue_pct"]) if champ_row else 0.0

            return {
                "summary": {
                    "month_count": len(monthly),
                    "total_revenue": total_rev,
                    "completed_invoices": completed,
                    "cancelled_invoices": cancelled,
                    "cancelled_value": cancelled_value,
                    "peak_month": str(peak_row["year_month"]) if peak_row else "",
                    "peak_revenue": float(peak_row["gross_revenue"]) if peak_row else 0.0,
                    "peak_aov": float(peak_row["avg_order_value"]) if peak_row else 0.0,
                    "country_count": len(countries),
                    "uk_share_pct": float(uk_row["revenue_share_pct"]) if uk_row else 0.0,
                    "total_rfm_customers": total_rfm_customers,
                    "rfm_total_revenue": round(sum(float(r["total_revenue"] or 0.0) for r in rfm), 2),
                    "champions_customer_share_pct": champ_cust_share,
                    "champions_revenue_share_pct": champ_rev_share,
                },
                "monthly_revenue": monthly,
                "top_products": top_products,
                "countries": countries,
                "rfm_segments": rfm,
            }

    @app.get("/api/graph/summary")
    def get_graph_summary() -> dict[str, Any]:
        with _connect_ro() as conn:
            v_row = _fetch_one(conn, "SELECT COUNT(*) AS c FROM graph_product_metrics")
            e_row = _fetch_one(conn, "SELECT COUNT(*) AS c FROM graph_top_edges")
            c_row = _fetch_one(conn, "SELECT COUNT(*) AS c FROM graph_communities")
            m_row = _fetch_one(conn, "SELECT COUNT(*) AS c FROM graph_motif_recommendations")
            conv = _fetch_all(conn, "SELECT * FROM pagerank_convergence ORDER BY iteration ASC")
            top_weighted = _fetch_all(
                conn,
                "SELECT * FROM graph_product_metrics ORDER BY weighted_rank ASC LIMIT 30",
            )
            top_gainers = _fetch_all(
                conn,
                """
                SELECT * FROM graph_product_metrics
                WHERE weighted_rank <= 100 AND rank_delta > 0
                ORDER BY rank_delta DESC, weighted_rank ASC
                LIMIT 12
                """,
            )
            communities = _fetch_all(
                conn,
                "SELECT * FROM graph_communities ORDER BY product_count DESC, total_revenue DESC LIMIT 30",
            )
            featured_ids = ["22423", "85123A", "85099B", "82483"]
            placeholders = ",".join("?" for _ in featured_ids)
            featured = _fetch_all(
                conn,
                f"""
                SELECT product_id, product_name, weighted_rank
                FROM graph_product_metrics
                WHERE product_id IN ({placeholders})
                """,
                tuple(featured_ids),
            )
            featured_order = {pid: i for i, pid in enumerate(featured_ids)}
            featured.sort(key=lambda r: featured_order.get(str(r["product_id"]), 99))

            return {
                "product_count": int(v_row["c"]) if v_row else 0,
                "serving_edge_count": int(e_row["c"]) if e_row else 0,
                "community_count": int(c_row["c"]) if c_row else 0,
                "motif_count": int(m_row["c"]) if m_row else 0,
                "total_mass": float(conv[-1]["total_mass"]) if conv else 0.0,
                "spark_csr_l1_diff": float(conv[-1]["spark_csr_l1_diff"]) if conv else 0.0,
                "convergence": conv,
                "top_weighted_products": top_weighted,
                "top_rank_gainers": top_gainers,
                "communities": communities,
                "featured_products": featured,
            }

    @app.get("/api/graph/ego/{product_id}")
    def get_graph_ego(product_id: str) -> dict[str, Any]:
        pid = product_id.strip()
        with _connect_ro() as conn:
            anchor = _fetch_one(
                conn,
                "SELECT * FROM graph_product_metrics WHERE product_id = ?",
                (pid,),
            )
            if anchor is None:
                raise HTTPException(status_code=404, detail=f"Product '{pid}' not found.")

            direct_edges = _fetch_all(
                conn,
                """
                SELECT * FROM graph_top_edges
                WHERE src_product_id = ?
                ORDER BY edge_weight DESC, co_purchase_count DESC
                LIMIT 10
                """,
                (pid,),
            )
            motifs = _fetch_all(
                conn,
                """
                SELECT * FROM graph_motif_recommendations
                WHERE source_product_id = ?
                ORDER BY cross_sell_score DESC
                LIMIT 5
                """,
                (pid,),
            )

            direct_ids = {str(e["dst_product_id"]) for e in direct_edges}
            missing_bridge_ids = sorted(
                {
                    str(m["bridge_product_id"])
                    for m in motifs
                    if str(m["bridge_product_id"]) not in direct_ids
                }
            )
            bridge_edges: list[dict[str, Any]] = []
            if missing_bridge_ids:
                placeholders = ",".join("?" for _ in missing_bridge_ids)
                bridge_edges = _fetch_all(
                    conn,
                    f"""
                    SELECT * FROM graph_top_edges
                    WHERE src_product_id = ? AND dst_product_id IN ({placeholders})
                    """,
                    (pid, *missing_bridge_ids),
                )

            return {
                "anchor": anchor,
                "direct_edges": direct_edges,
                "bridge_edges": bridge_edges,
                "motif_recommendations": motifs,
            }

    @app.get("/api/products/search")
    def search_products(
        q: str = Query(default="", max_length=80),
        limit: int = Query(default=20, ge=1, le=50),
    ) -> dict[str, Any]:
        query = q.strip()
        with _connect_ro() as conn:
            if not query:
                rows = _fetch_all(
                    conn,
                    """
                    SELECT product_id, product_name, unit_price, total_orders,
                           total_revenue, weighted_rank, unweighted_rank, rank_delta,
                           weighted_pagerank, community_label, in_degree, out_degree
                    FROM graph_product_metrics
                    ORDER BY (out_degree > 0) DESC, weighted_rank ASC
                    LIMIT ?
                    """,
                    (limit,),
                )
            else:
                like_q = f"%{query}%"
                prefix_q = f"{query}%"
                rows = _fetch_all(
                    conn,
                    """
                    SELECT product_id, product_name, unit_price, total_orders,
                           total_revenue, weighted_rank, unweighted_rank, rank_delta,
                           weighted_pagerank, community_label, in_degree, out_degree
                    FROM graph_product_metrics
                    WHERE product_id LIKE ? COLLATE NOCASE
                       OR product_name LIKE ? COLLATE NOCASE
                       OR community_label LIKE ? COLLATE NOCASE
                    ORDER BY
                        CASE
                            WHEN UPPER(product_id) = UPPER(?) THEN 0
                            WHEN UPPER(product_id) LIKE UPPER(?) THEN 1
                            WHEN UPPER(product_name) LIKE UPPER(?) THEN 2
                            ELSE 3
                        END,
                        weighted_rank ASC
                    LIMIT ?
                    """,
                    (like_q, like_q, like_q, query, prefix_q, prefix_q, limit),
                )
            return {"query": query, "results": rows}

    @app.get("/api/benchmarks")
    def get_benchmarks() -> dict[str, Any]:
        with _connect_ro() as conn:
            sql_storage = _fetch_all(conn, "SELECT * FROM benchmark_results")
            spark_tuning = _fetch_all(conn, "SELECT * FROM graph_benchmark_results")
            scaling = _fetch_all(
                conn,
                "SELECT * FROM scaling_benchmark_results ORDER BY target_rows ASC, engine_name ASC",
            )
            return {
                "sql_storage": sql_storage,
                "spark_tuning": spark_tuning,
                "scaling": scaling,
            }

    # Serve built Vite SPA if present (single-command offline demo at :8000)
    if WEB_DIST_DIR.is_dir():
        assets_dir = WEB_DIST_DIR / "assets"
        if assets_dir.is_dir():
            app.mount("/assets", StaticFiles(directory=str(assets_dir)), name="assets")

        @app.get("/", include_in_schema=False)
        def serve_root() -> FileResponse:
            return FileResponse(WEB_DIST_DIR / "index.html")

        @app.get("/{full_path:path}", include_in_schema=False)
        def serve_spa(full_path: str) -> FileResponse:
            if full_path.startswith("api/"):
                raise HTTPException(status_code=404, detail="API endpoint not found.")
            candidate = (WEB_DIST_DIR / full_path).resolve()
            if (
                candidate.is_file()
                and WEB_DIST_DIR.resolve() in candidate.parents
            ):
                return FileResponse(candidate)
            return FileResponse(WEB_DIST_DIR / "index.html")

    return app


app = create_app()
