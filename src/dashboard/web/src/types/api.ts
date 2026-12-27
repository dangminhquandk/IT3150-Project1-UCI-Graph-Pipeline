// Định nghĩa kiểu dữ liệu TypeScript khớp 1-1 với JSON trả về từ FastAPI (/api/*)
export interface DataQualityRow {
  step_order: number;
  check_name: string;
  raw_records_count: number;
  affected_records: number;
  retained_records: number;
  rate_pct: number;
  resolution_method: string;
}

export interface StorageComparisonRow {
  storage_layer: string;
  format_name: string;
  compression_codec: string;
  partition_strategy: string;
  row_count: number;
  total_size_mb: number;
  compression_ratio: number;
  file_count: number;
  avg_file_size_mb: number;
  notes: string;
}

export interface OverviewResponse {
  kpis: {
    raw_rows: number;
    clean_rows: number;
    sku_count: number;
    total_revenue: number;
    completed_invoices: number;
    cancelled_invoices: number;
    raw_size_mb: number;
    refined_size_mb: number;
    refined_ratio: number;
    partitioned_size_mb: number;
    partitioned_ratio: number;
    partition_overhead_mb: number;
    lpa_clusters: number;
    motif_count: number;
    total_mass: number;
    spark_csr_l1_diff: number;
  };
  data_quality_report: DataQualityRow[];
  storage_comparison: StorageComparisonRow[];
}

export interface MonthlyRevenueRow {
  year: number;
  month: number;
  year_month: string;
  completed_invoices: number;
  cancelled_invoices: number;
  total_units_sold: number;
  gross_revenue: number;
  cancelled_value: number;
  avg_order_value: number;
  unique_customers: number;
}

export interface TopProductRow {
  stock_code: string;
  description: string;
  unit_price: number;
  invoice_count: number;
  total_quantity: number;
  total_revenue: number;
}

export interface CountrySummaryRow {
  country: string;
  completed_invoices: number;
  cancelled_invoices: number;
  unique_customers: number;
  total_quantity: number;
  total_revenue: number;
  revenue_share_pct: number;
}

export interface RfmSegmentRow {
  segment_id: number;
  segment_name: string;
  customer_count: number;
  avg_recency_days: number;
  avg_frequency_orders: number;
  avg_monetary_spend: number;
  total_revenue: number;
  share_of_revenue_pct: number;
}

export interface BatchResponse {
  summary: {
    month_count: number;
    total_revenue: number;
    completed_invoices: number;
    cancelled_invoices: number;
    cancelled_value: number;
    peak_month: string;
    peak_revenue: number;
    peak_aov: number;
    country_count: number;
    uk_share_pct: number;
    total_rfm_customers: number;
    rfm_total_revenue: number;
    champions_customer_share_pct: number;
    champions_revenue_share_pct: number;
  };
  monthly_revenue: MonthlyRevenueRow[];
  top_products: TopProductRow[];
  countries: CountrySummaryRow[];
  rfm_segments: RfmSegmentRow[];
}

export interface ProductMetricRow {
  product_id: string;
  product_name: string;
  unit_price: number;
  total_orders: number;
  total_quantity?: number;
  total_revenue: number;
  in_degree: number;
  out_degree: number;
  weighted_degree?: number;
  weighted_pagerank: number;
  unweighted_pagerank?: number;
  weighted_rank: number;
  unweighted_rank: number;
  rank_delta: number;
  community_id?: number;
  community_label: string;
}

export interface ConvergenceRow {
  iteration: number;
  l1_residual: number;
  csr_l1_residual: number;
  total_mass: number;
  spark_step_sec: number;
  csr_step_sec: number;
  spark_csr_l1_diff: number;
}

export interface CommunityRow {
  community_id: number;
  community_label: string;
  product_count: number;
  edge_count: number;
  top_keywords: string;
  top_anchor_product_id: string;
  top_anchor_product_name: string;
  sum_weighted_pagerank: number;
  total_revenue: number;
}

export interface TopEdgeRow {
  src_product_id: string;
  dst_product_id: string;
  src_name: string;
  dst_name: string;
  co_purchase_count: number;
  confidence: number;
  lift: number;
  jaccard: number;
  edge_weight: number;
}

export interface MotifRecRow {
  source_product_id: string;
  source_name: string;
  bridge_product_id: string;
  bridge_name: string;
  recommended_product_id: string;
  recommended_name: string;
  recommended_price: number;
  ab_count: number;
  bc_count: number;
  ab_lift: number;
  bc_lift: number;
  target_weighted_pagerank: number;
  cross_sell_score: number;
}

export interface GraphSummaryResponse {
  product_count: number;
  serving_edge_count: number;
  community_count: number;
  motif_count: number;
  total_mass: number;
  spark_csr_l1_diff: number;
  convergence: ConvergenceRow[];
  top_weighted_products: ProductMetricRow[];
  top_rank_gainers: ProductMetricRow[];
  communities: CommunityRow[];
  featured_products: Array<{
    product_id: string;
    product_name: string;
    weighted_rank: number;
  }>;
}

export interface EgoGraphResponse {
  anchor: ProductMetricRow;
  direct_edges: TopEdgeRow[];
  bridge_edges: TopEdgeRow[];
  motif_recommendations: MotifRecRow[];
}

export interface SearchProductsResponse {
  query: string;
  results: ProductMetricRow[];
}

export interface SqlBenchmarkRow {
  query_id: string;
  query_name: string;
  query_complexity: string;
  storage_architecture: string;
  execution_time_sec: number;
  bytes_read_mb: number;
  rows_scanned: number;
  ram_usage_mb: number;
  speedup_vs_csv: number;
  io_reduction_pct: number;
  predicate_pushdown_active: number;
  partition_pruning_active: number;
}

export interface SparkTuningRow {
  engine_config: string;
  partitions: number;
  cache_enabled: number;
  num_transactions: number;
  num_baskets: number;
  num_vertices: number;
  num_edges: number;
  graph_build_sec: number;
  gf_pagerank_sec: number;
  weighted_pagerank_sec: number;
  lpa_sec: number;
  motif_sec: number;
  total_time_sec: number;
  peak_ram_mb: number;
  notes: string;
}

export interface ScalingBenchmarkRow {
  scale_label: string;
  target_rows: number;
  engine_name: string;
  clean_completed_rows: number;
  num_baskets: number;
  num_vertices: number;
  num_edges: number;
  etl_and_build_sec: number;
  pagerank_sec: number;
  total_time_sec: number;
  peak_ram_mb: number;
  growth_vs_250k: number;
}

export interface BenchmarksResponse {
  sql_storage: SqlBenchmarkRow[];
  spark_tuning: SparkTuningRow[];
  scaling: ScalingBenchmarkRow[];
}
