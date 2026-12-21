-- ============================================================================
-- IT3150 - Project 1: Distributed UCI Retail Lakehouse & Graph Serving DB
-- Pure SQLite 3 Schema (14 Serving & Benchmark Tables)
-- ============================================================================

-- 1. LAKEHOUSE VERACITY & STORAGE COMPARISON
CREATE TABLE IF NOT EXISTS data_quality_report (
    step_order INTEGER PRIMARY KEY,
    check_name TEXT NOT NULL,
    raw_records_count INTEGER NOT NULL,
    affected_records INTEGER NOT NULL,
    retained_records INTEGER NOT NULL,
    rate_pct REAL NOT NULL,
    resolution_method TEXT NOT NULL,
    updated_at TEXT DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS storage_comparison (
    storage_layer TEXT PRIMARY KEY,
    format_name TEXT NOT NULL,
    compression_codec TEXT NOT NULL,
    partition_strategy TEXT NOT NULL,
    row_count INTEGER NOT NULL,
    total_size_mb REAL NOT NULL,
    compression_ratio REAL NOT NULL,
    file_count INTEGER NOT NULL,
    avg_file_size_mb REAL NOT NULL,
    notes TEXT
);

-- 2. PURE SPARK SQL BATCH ANALYTICS & NTILE(4) RFM
CREATE TABLE IF NOT EXISTS batch_monthly_revenue (
    year INTEGER NOT NULL,
    month INTEGER NOT NULL,
    year_month TEXT PRIMARY KEY,
    completed_invoices INTEGER NOT NULL,
    cancelled_invoices INTEGER NOT NULL,
    total_units_sold INTEGER NOT NULL,
    gross_revenue REAL NOT NULL,
    cancelled_value REAL NOT NULL,
    avg_order_value REAL NOT NULL,
    unique_customers INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS batch_top_products (
    stock_code TEXT PRIMARY KEY,
    description TEXT NOT NULL,
    unit_price REAL NOT NULL,
    invoice_count INTEGER NOT NULL,
    total_quantity INTEGER NOT NULL,
    total_revenue REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS batch_country_summary (
    country TEXT PRIMARY KEY,
    completed_invoices INTEGER NOT NULL,
    cancelled_invoices INTEGER NOT NULL,
    unique_customers INTEGER NOT NULL,
    total_quantity INTEGER NOT NULL,
    total_revenue REAL NOT NULL,
    revenue_share_pct REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS batch_rfm_segments (
    segment_id INTEGER PRIMARY KEY,
    segment_name TEXT NOT NULL,
    customer_count INTEGER NOT NULL,
    avg_recency_days REAL NOT NULL,
    avg_frequency_orders REAL NOT NULL,
    avg_monetary_spend REAL NOT NULL,
    total_revenue REAL NOT NULL,
    share_of_revenue_pct REAL NOT NULL
);

-- 3. GRAPH ANALYTICS (WEIGHTED PAGERANK + GRAPHFRAMES 0.8.3)
CREATE TABLE IF NOT EXISTS graph_product_metrics (
    product_id TEXT PRIMARY KEY,
    product_name TEXT NOT NULL,
    unit_price REAL NOT NULL,
    total_orders INTEGER NOT NULL,
    total_quantity INTEGER NOT NULL,
    total_revenue REAL NOT NULL,
    in_degree INTEGER NOT NULL,
    out_degree INTEGER NOT NULL,
    weighted_degree REAL NOT NULL,
    weighted_pagerank REAL NOT NULL,
    unweighted_pagerank REAL NOT NULL,
    weighted_rank INTEGER NOT NULL,
    unweighted_rank INTEGER NOT NULL,
    rank_delta INTEGER NOT NULL,
    community_id INTEGER NOT NULL,
    community_label TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS pagerank_convergence (
    iteration INTEGER PRIMARY KEY,
    l1_residual REAL NOT NULL,
    csr_l1_residual REAL NOT NULL,
    total_mass REAL NOT NULL,
    spark_step_sec REAL NOT NULL,
    csr_step_sec REAL NOT NULL,
    spark_csr_l1_diff REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS graph_communities (
    community_id INTEGER PRIMARY KEY,
    community_label TEXT NOT NULL,
    product_count INTEGER NOT NULL,
    edge_count INTEGER NOT NULL,
    top_keywords TEXT NOT NULL,
    top_anchor_product_id TEXT NOT NULL,
    top_anchor_product_name TEXT NOT NULL,
    sum_weighted_pagerank REAL NOT NULL,
    total_revenue REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS graph_top_edges (
    src_product_id TEXT NOT NULL,
    dst_product_id TEXT NOT NULL,
    src_name TEXT NOT NULL,
    dst_name TEXT NOT NULL,
    co_purchase_count INTEGER NOT NULL,
    confidence REAL NOT NULL,
    lift REAL NOT NULL,
    jaccard REAL NOT NULL,
    edge_weight REAL NOT NULL,
    PRIMARY KEY (src_product_id, dst_product_id)
);

CREATE TABLE IF NOT EXISTS graph_motif_recommendations (
    source_product_id TEXT NOT NULL,
    source_name TEXT NOT NULL,
    bridge_product_id TEXT NOT NULL,
    bridge_name TEXT NOT NULL,
    recommended_product_id TEXT NOT NULL,
    recommended_name TEXT NOT NULL,
    recommended_price REAL NOT NULL,
    ab_count INTEGER NOT NULL,
    bc_count INTEGER NOT NULL,
    ab_lift REAL NOT NULL,
    bc_lift REAL NOT NULL,
    target_weighted_pagerank REAL NOT NULL,
    cross_sell_score REAL NOT NULL,
    PRIMARY KEY (source_product_id, bridge_product_id, recommended_product_id)
);

-- 4. EMPIRICAL BENCHMARKS (SQL STORAGE, SPARK TUNING, SCALING 250K-3M)
CREATE TABLE IF NOT EXISTS benchmark_results (
    experiment_id INTEGER PRIMARY KEY AUTOINCREMENT,
    query_id TEXT NOT NULL,
    query_name TEXT NOT NULL,
    query_complexity TEXT NOT NULL,
    storage_architecture TEXT NOT NULL,
    execution_time_sec REAL NOT NULL,
    bytes_read_mb REAL NOT NULL,
    rows_scanned INTEGER NOT NULL,
    ram_usage_mb REAL NOT NULL,
    speedup_vs_csv REAL NOT NULL,
    io_reduction_pct REAL NOT NULL,
    predicate_pushdown_active INTEGER NOT NULL,
    partition_pruning_active INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS graph_benchmark_results (
    engine_config TEXT PRIMARY KEY,
    partitions INTEGER NOT NULL,
    cache_enabled INTEGER NOT NULL,
    num_transactions INTEGER NOT NULL,
    num_baskets INTEGER NOT NULL,
    num_vertices INTEGER NOT NULL,
    num_edges INTEGER NOT NULL,
    graph_build_sec REAL NOT NULL,
    gf_pagerank_sec REAL NOT NULL,
    weighted_pagerank_sec REAL NOT NULL,
    lpa_sec REAL NOT NULL,
    motif_sec REAL NOT NULL,
    total_time_sec REAL NOT NULL,
    peak_ram_mb REAL NOT NULL,
    notes TEXT
);

CREATE TABLE IF NOT EXISTS scaling_benchmark_results (
    scale_label TEXT NOT NULL,
    target_rows INTEGER NOT NULL,
    engine_name TEXT NOT NULL,
    clean_completed_rows INTEGER NOT NULL,
    num_baskets INTEGER NOT NULL,
    num_vertices INTEGER NOT NULL,
    num_edges INTEGER NOT NULL,
    etl_and_build_sec REAL NOT NULL,
    pagerank_sec REAL NOT NULL,
    total_time_sec REAL NOT NULL,
    peak_ram_mb REAL NOT NULL,
    growth_vs_250k REAL NOT NULL,
    PRIMARY KEY (target_rows, engine_name)
);
