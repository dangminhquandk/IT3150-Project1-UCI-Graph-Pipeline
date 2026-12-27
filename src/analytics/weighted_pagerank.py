"""Cài đặt tường minh thuật toán Weighted PageRank trên cả mảng nén CSR (1 máy) và PySpark (phân tán).

Đặc tả thuật toán 4 bước (lõi CLO1):
1. Công thức toán học:
   Với đồ thị có hướng có trọng số G = (V, E, w), xác suất nhảy ngẫu nhiên alpha = 0.15
   và tập đỉnh treo D = {u in V : W_out(u) = 0} (không có cạnh đi ra):
       PR^(t+1)(v) = alpha / |V| + (1 - alpha) * (
           sum_{(u,v) in E} PR^(t)(u) * (w_uv / W_out(u))
           + (1 / |V|) * sum_{u in D} PR^(t)(u)
       )
2. Độ phức tạp & điểm nghẽn:
   - Bản CSR đơn luồng: thời gian O(|V| + |E|) và bộ nhớ liền kề O(|V| + |E|) mỗi vòng lặp.
   - Bản PySpark phân tán: tiền tính & cache cạnh chuẩn hóa 1 lần vào MEMORY_AND_DISK; mỗi vòng
     thực hiện join + groupBy và gọi localCheckpoint định kỳ để cắt ngắn chuỗi phụ thuộc RDD/plan.
3. Bất biến kiểm chứng:
   - Bảo toàn tổng xác suất: |sum_v PR^(t)(v) - 1.0| < 1e-11 (CSR) và < 1e-9 (Spark) ở mọi vòng.
   - Tính không âm: PR^(t)(v) > 0 với mọi đỉnh v.
   - Khớp số học giữa 2 bản cài: ||PR_Spark - PR_CSR||_1 < 1e-7.
4. Trường hợp biên:
   - Đồ thị rỗng (|V|=0), đồ thị không có cạnh (|E|=0, mọi đỉnh đều treo), đỉnh cô lập,
     đỉnh treo (d+(u)=0) và loại bỏ cạnh có trọng số <= 0.
"""

from __future__ import annotations

import time
from collections.abc import Iterable
from dataclasses import dataclass

import numpy as np
import pandas as pd
from pyspark import StorageLevel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class CSRWeightedGraph:
    """Cấu trúc mảng nén CSR (Compressed Sparse Row) cho đồ thị có hướng có trọng số.

    Các cạnh đi ra từ đỉnh u nằm liên tiếp trong indices[indptr[u]:indptr[u+1]]
    với trọng số đã chuẩn hóa tương ứng trong norm_weights[indptr[u]:indptr[u+1]].
    """

    vertex_ids: list[str]
    id_to_idx: dict[str, int]
    indptr: np.ndarray
    indices: np.ndarray
    norm_weights: np.ndarray
    out_counts: np.ndarray
    dangling_mask: np.ndarray


def build_csr_weighted_graph(
    vertex_ids: Iterable[str],
    edges: pd.DataFrame | Iterable[tuple[str, str, float]],
    weight_col: str = "edge_weight",
) -> CSRWeightedGraph:
    """Dựng 3 mảng CSR (indptr, indices, norm_weights) thuần Python/NumPy, không dùng thư viện đồ thị ngoài."""
    v_list = sorted({str(v) for v in vertex_ids})
    n = len(v_list)
    id_to_idx = {vid: i for i, vid in enumerate(v_list)}

    adj: list[list[tuple[int, float]]] = [[] for _ in range(n)]
    if isinstance(edges, pd.DataFrame):
        if not edges.empty:
            for src, dst, w in zip(
                edges["src"].astype(str),
                edges["dst"].astype(str),
                edges[weight_col].astype(float),
                strict=True,
            ):
                u_idx = id_to_idx.get(src)
                v_idx = id_to_idx.get(dst)
                if u_idx is not None and v_idx is not None and u_idx != v_idx and w > 0.0:
                    adj[u_idx].append((v_idx, float(w)))
    else:
        for src, dst, w in edges:
            u_idx = id_to_idx.get(str(src))
            v_idx = id_to_idx.get(str(dst))
            w_val = float(w)
            if u_idx is not None and v_idx is not None and u_idx != v_idx and w_val > 0.0:
                adj[u_idx].append((v_idx, w_val))

    indptr = np.zeros(n + 1, dtype=np.int64)
    out_counts = np.zeros(n, dtype=np.int64)
    dangling_mask = np.zeros(n, dtype=bool)
    flat_indices: list[int] = []
    flat_weights: list[float] = []

    for u_idx in range(n):
        nbrs = adj[u_idx]
        if not nbrs:
            dangling_mask[u_idx] = True
            indptr[u_idx + 1] = indptr[u_idx]
            continue

        # Gộp các cạnh song song trùng (u, v) rồi sắp xếp theo chỉ số đỉnh đích để duyệt thân thiện bộ nhớ đệm
        merged: dict[int, float] = {}
        for v_idx, w_val in nbrs:
            merged[v_idx] = merged.get(v_idx, 0.0) + w_val

        total_w = sum(merged.values())
        if total_w <= 0.0:
            dangling_mask[u_idx] = True
            indptr[u_idx + 1] = indptr[u_idx]
            continue

        sorted_targets = sorted(merged.items())
        out_counts[u_idx] = len(sorted_targets)
        indptr[u_idx + 1] = indptr[u_idx] + len(sorted_targets)
        for v_idx, w_val in sorted_targets:
            flat_indices.append(v_idx)
            flat_weights.append(w_val / total_w)

    return CSRWeightedGraph(
        vertex_ids=v_list,
        id_to_idx=id_to_idx,
        indptr=indptr,
        indices=np.asarray(flat_indices, dtype=np.int64),
        norm_weights=np.asarray(flat_weights, dtype=np.float64),
        out_counts=out_counts,
        dangling_mask=dangling_mask,
    )


# Triển khai Weighted PageRank trên mảng nén CSR (Python/NumPy)
def run_weighted_pagerank_csr(
    vertex_ids: Iterable[str],
    edges: pd.DataFrame | Iterable[tuple[str, str, float]],
    reset_prob: float = 0.15,
    max_iter: int = 15,
    tol: float = 1e-7,
    weight_col: str = "edge_weight",
) -> tuple[pd.DataFrame, list[dict[str, float | int]]]:
    """Chạy Weighted PageRank lặp trên mảng nén CSR kèm phân phối đều xác suất từ các đỉnh treo."""
    csr = build_csr_weighted_graph(vertex_ids=vertex_ids, edges=edges, weight_col=weight_col)
    n = len(csr.vertex_ids)
    if n == 0:
        return pd.DataFrame(columns=["id", "weighted_pagerank"]), []

    alpha = float(reset_prob)
    pr = np.full(n, 1.0 / n, dtype=np.float64)
    history: list[dict[str, float | int]] = []
    has_edges = len(csr.indices) > 0

    for it in range(1, max_iter + 1):
        t0 = time.perf_counter()
        dangling_mass = float(pr[csr.dangling_mask].sum())

        if has_edges:
            edge_flow = np.repeat(pr, csr.out_counts) * csr.norm_weights
            incoming = np.bincount(csr.indices, weights=edge_flow, minlength=n)
        else:
            incoming = np.zeros(n, dtype=np.float64)

        pr_next = (alpha / n) + (1.0 - alpha) * ((dangling_mass / n) + incoming)
        total_mass = float(pr_next.sum())
        if abs(total_mass - 1.0) >= 1e-11:
            raise AssertionError(
                f"Weighted PageRank CSR mass conservation violated at iter {it}: {total_mass}"
            )

        l1_residual = float(np.abs(pr_next - pr).sum())
        step_sec = time.perf_counter() - t0
        history.append(
            {
                "iteration": it,
                "csr_l1_residual": l1_residual,
                "total_mass": total_mass,
                "csr_step_sec": step_sec,
            }
        )
        pr = pr_next
        if l1_residual < tol:
            break

    scores_pdf = pd.DataFrame(
        {
            "id": csr.vertex_ids,
            "weighted_pagerank": pr,
        }
    )
    return scores_pdf, history

# Triển khai Weighted PageRank phân tán trên PySpark DataFrame
def run_weighted_pagerank_spark(
    vertices_df: DataFrame,
    edges_df: DataFrame,
    reset_prob: float = 0.15,
    max_iter: int = 15,
    tol: float = 1e-7,
    checkpoint_interval: int = 5,
    weight_col: str = "edge_weight",
) -> tuple[DataFrame, list[dict[str, float | int]]]:
    """Chạy Weighted PageRank phân tán trên PySpark DataFrame có cắt ngắn lineage bằng localCheckpoint."""
    v_ids = (
        vertices_df.select(F.col("id").cast("string").alias("id"))
        .dropDuplicates(["id"])
        .localCheckpoint(eager=True)
    )
    n = v_ids.count()

    if n == 0:
        empty_df = vertices_df.sparkSession.createDataFrame(
            [], "id STRING, weighted_pagerank DOUBLE"
        )
        return empty_df, []

    alpha = float(reset_prob)

    # Tiền tính trọng số chuyển xác suất w_uv / W_out(u) một lần và checkpoint/cache lại
    # để vòng lặp PageRank không bao giờ phải tính lại đồ thị từ CoPurchaseGraphBuilder
    clean_edges = (
        edges_df.select(
            F.col("src").cast("string").alias("src"),
            F.col("dst").cast("string").alias("dst"),
            F.col(weight_col).cast("double").alias("_w"),
        )
        .filter((F.col("src") != F.col("dst")) & (F.col("_w") > 0.0))
        .join(v_ids.select(F.col("id").alias("src")), on="src", how="inner")
        .join(v_ids.select(F.col("id").alias("dst")), on="dst", how="inner")
        .groupBy("src", "dst")
        .agg(F.sum("_w").alias("_w"))
    )
    out_totals = clean_edges.groupBy("src").agg(F.sum("_w").alias("_w_out"))
    norm_edges = (
        clean_edges.join(out_totals, on="src", how="inner")
        .filter(F.col("_w_out") > 0.0)
        .select(
            "src",
            "dst",
            (F.col("_w") / F.col("_w_out")).alias("norm_weight"),
        )
        .localCheckpoint(eager=True)
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    _ = norm_edges.count()

    dangling_ids = (
        v_ids.join(out_totals.select(F.col("src").alias("id")), on="id", how="left_anti")
        .localCheckpoint(eager=True)
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    _ = dangling_ids.count()

    pr_df = (
        v_ids.select(
            "id",
            F.lit(1.0 / float(n)).cast("double").alias("pr"),
        )
        .localCheckpoint(eager=True)
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    _ = pr_df.count()

    history: list[dict[str, float | int]] = []
    try:
        for it in range(1, max_iter + 1):
            t0 = time.perf_counter()

            dangling_row = (
                pr_df.join(dangling_ids, on="id", how="inner")
                .agg(F.coalesce(F.sum("pr"), F.lit(0.0)).alias("dm"))
                .collect()[0]
            )
            dangling_mass = float(dangling_row["dm"])
            base_mass = (alpha / float(n)) + (1.0 - alpha) * (dangling_mass / float(n))

            incoming_df = (
                norm_edges.join(
                    pr_df.select(F.col("id").alias("src"), F.col("pr")),
                    on="src",
                    how="inner",
                )
                .groupBy(F.col("dst").alias("id"))
                .agg(F.sum(F.col("pr") * F.col("norm_weight")).alias("incoming"))
            )

            next_with_prev = (
                pr_df.select("id", F.col("pr").alias("prev_pr"))
                .join(incoming_df, on="id", how="left")
                .select(
                    "id",
                    "prev_pr",
                    (
                        F.lit(base_mass)
                        + F.lit(1.0 - alpha) * F.coalesce(F.col("incoming"), F.lit(0.0))
                    ).alias("pr"),
                )
            )

            # Cắt ngắn cây kế hoạch Catalyst/RDD định kỳ mỗi 5 vòng để tránh phình bộ nhớ trên Driver
            if checkpoint_interval > 0 and it % checkpoint_interval == 0:
                next_with_prev = next_with_prev.localCheckpoint(eager=True)

            next_with_prev = next_with_prev.persist(StorageLevel.MEMORY_AND_DISK)
            metrics_row = next_with_prev.agg(
                F.sum(F.abs(F.col("pr") - F.col("prev_pr"))).alias("l1_res"),
                F.sum("pr").alias("total_mass"),
            ).collect()[0]

            l1_residual = float(metrics_row["l1_res"] or 0.0)
            total_mass = float(metrics_row["total_mass"] or 0.0)
            step_sec = time.perf_counter() - t0

            if abs(total_mass - 1.0) >= 1e-9:
                raise AssertionError(
                    f"Weighted PageRank Spark mass conservation violated at iter {it}: {total_mass}"
                )

            history.append(
                {
                    "iteration": it,
                    "l1_residual": l1_residual,
                    "total_mass": total_mass,
                    "spark_step_sec": step_sec,
                }
            )

            old_pr_df = pr_df
            pr_df = next_with_prev.select("id", "pr")
            old_pr_df.unpersist(blocking=False)

            if l1_residual < tol:
                break

        result_df = pr_df.select(
            "id",
            F.col("pr").alias("weighted_pagerank"),
        ).localCheckpoint(eager=True)
        return result_df, history
    finally:
        pr_df.unpersist(blocking=False)
        norm_edges.unpersist(blocking=False)
        dangling_ids.unpersist(blocking=False)
        v_ids.unpersist(blocking=False)
