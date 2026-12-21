"""Explicit Weighted PageRank Implementations: CSR (Single-Node) & Distributed PySpark.

4-Step Algorithmic Specification (CLO1 Core):
1. Mathematical Formulation:
   Given directed weighted graph G = (V, E, w) with random-jump probability alpha = 0.15
   and dangling vertex set D = {u in V : W_out(u) = 0} where W_out(u) = sum_{(u,v) in E} w_uv:
       PR^(t+1)(v) = alpha / |V| + (1 - alpha) * (
           sum_{(u,v) in E} PR^(t)(u) * (w_uv / W_out(u))
           + (1 / |V|) * sum_{u in D} PR^(t)(u)
       )
2. Asymptotic Complexity & Bottlenecks:
   - CSR single-node power iteration: O(|V| + |E|) time and O(|V| + |E|) contiguous memory per step.
   - Distributed PySpark iteration: static normalized edges are cached once in MEMORY_AND_DISK;
     each iteration performs one partitioned join + groupBy aggregation O((|V| + |E|)/P),
     and periodically executes localCheckpoint() to truncate Catalyst/RDD lineage.
3. Loop Invariants:
   - Probability Mass Conservation: |sum_{v in V} PR^(t)(v) - 1.0| < 1e-11 at every iteration t.
   - Non-negativity: PR^(t)(v) > 0 for all v in V.
   - Numerical Parity: ||PR_Spark - PR_CSR||_1 < 1e-7 when run with identical parameters.
4. Adversarial Edge Cases:
   - Empty graph (|V|=0), edgeless graph (|E|=0, all vertices dangling), isolated nodes,
     sinks/dangling nodes (d^+(u) = 0), and non-positive edge weights filtered cleanly.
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
    """Compressed Sparse Row (CSR) representation of a weighted directed graph."""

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
    """Construct CSR arrays (indptr, indices, norm_weights) without external graph libraries."""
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

        # Aggregate any parallel edges into canonical sorted CSR targets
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


def run_weighted_pagerank_csr(
    vertex_ids: Iterable[str],
    edges: pd.DataFrame | Iterable[tuple[str, str, float]],
    reset_prob: float = 0.15,
    max_iter: int = 15,
    tol: float = 1e-7,
    weight_col: str = "edge_weight",
) -> tuple[pd.DataFrame, list[dict[str, float | int]]]:
    """Run Weighted PageRank over CSR arrays with dangling-node redistribution."""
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


def run_weighted_pagerank_spark(
    vertices_df: DataFrame,
    edges_df: DataFrame,
    reset_prob: float = 0.15,
    max_iter: int = 15,
    tol: float = 1e-7,
    checkpoint_interval: int = 5,
    weight_col: str = "edge_weight",
) -> tuple[DataFrame, list[dict[str, float | int]]]:
    """Run distributed Weighted PageRank on PySpark DataFrames with periodic localCheckpoint."""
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

    # Precompute static normalized transition weights w_uv / W_out(u) and checkpoint once
    # so iterative joins never replay upstream CoPurchaseGraphBuilder lineage.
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

            # Truncate Catalyst/RDD lineage periodically to prevent Driver plan growth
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
