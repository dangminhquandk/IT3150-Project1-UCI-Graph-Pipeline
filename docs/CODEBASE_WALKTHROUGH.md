# BẢN ĐỒ GIẢI PHẪU CODEBASE (ĐỌC HIỂU 100% TRONG 30 PHÚT)

Tài liệu giúp người thực hiện nắm chắc **từng thư mục, từng tệp, từng hàm và từng cấu trúc dữ liệu** trong repo để giải thích rành mạch bất kỳ dòng code nào khi bảo vệ vấn đáp.

---

## 1. Sơ Đồ Cây Thư Mục Sạch Của Dự Án

```text
├── configs/
│   ├── app_config.yaml                  # Tham số pipeline (Spark 4g, basket [2,80], support=5, lift=1.2)
│   └── spark-defaults.conf              # KryoSerializer, AQE, GraphFrames 0.8.3 defaults
├── docker/
│   ├── Dockerfile.spark                 # Image Spark 3.5.3 + JAR GraphFrames 0.8.3
│   └── docker-compose.yml               # Cụm 3 container: spark-master + 2 spark-worker
├── docs/
│   ├── BAO_CAO_DO_AN_PROJECT_1.md       # Báo cáo đồ án chuẩn SoICT (5 chương)
│   ├── SLIDE_DECK_OUTLINE.md            # Kịch bản 12 slide bảo vệ + lời thoại 10 phút
│   ├── DEFENSE_QA_20_QUESTIONS.md       # 20 câu hỏi xoáy & đáp án trỏ đúng file:symbol:line
│   └── CODEBASE_WALKTHROUGH.md          # Tài liệu giải phẫu mã nguồn này
├── hustack/                             # Minh chứng HUSTack Giai đoạn 1 (Bất khả xâm phạm)
├── project/                             # Đề cương gốc & Email gửi GVHD
├── scripts/
│   ├── run_pipeline.py                  # Điểm vào chính chạy toàn trình 5 bước
│   └── submit_cluster_pipeline.sh       # Submit job lên cụm Spark Standalone Docker
├── sql/
│   └── init.sql                         # DDL SQLite 3 khởi tạo 14 bảng Serving Layer
├── src/
│   ├── config.py                        # Dataclass LakehouseConfig, GraphAnalyticsConfig, DatabaseConfig
│   ├── ingestion/uci_loader.py          # Tải UCI Online Retail II, trích Catalog, hàm scale 250K-3M
│   ├── storage/lakehouse_manager.py     # Làm sạch Veracity 6 bước & xuất Parquet 3 tầng
│   ├── batch/batch_processor.py         # 4 truy vấn thuần Spark SQL (Doanh thu, Top20, Quốc gia, RFM NTILE(4))
│   ├── pipeline/graph_builder.py        # CoPurchaseGraphBuilder (Half-Matrix Self-Join + Backbone top-12)
│   ├── analytics/
│   │   ├── weighted_pagerank.py         # Tự cài Weighted PageRank (CSR Python/NumPy & PySpark DataFrame)
│   │   └── graph_analytics.py           # Kết hợp Weighted PR + GraphFrames PR, LPA, 2-Hop Motif
│   ├── benchmark/pipeline_benchmark.py  # 3 Benchmark: SQL Storage, Spark Tuning, Scaling 250K-3M
│   ├── serving/db_client.py             # Client sqlite3 thuần quản lý data/serving_layer.db
│   ├── utils/
│   │   ├── logger.py                    # Logger chuẩn stdout ISO8601
│   │   └── spark_session.py             # SparkSession Builder kèm cờ Java 21 --add-opens
│   └── dashboard/
│       ├── api.py                       # Backend FastAPI chỉ-đọc (SQLite ?mode=ro) + phục vụ SPA dist/
│       └── web/                         # React/TS/Tailwind Warm Editorial (Recharts, SVG Ego-Network, @fontsource)
└── tests/                               # 18 bài test PyTest tách 4 module kiểm thử độc lập
```

---

## 2. Luồng Thực Thi Toàn Trình Từ `scripts/run_pipeline.py`

1. **`ServingDatabaseClient.reset_database()`** (`src/serving/db_client.py:29`): Xóa tệp SQLite cũ (nếu có) và chạy `sql/init.sql` tạo sạch 14 bảng.
2. **`prepare_uci_raw_datasets()`** (`src/ingestion/uci_loader.py:318`):
   - `download_uci_online_retail_ii()` tải file ZIP (`43.51 MB`) từ UCI (có kiểm tra cache & retry 3 lần) và giải nén `data/raw/online_retail_II.xlsx`.
   - `parse_uci_excel_to_dataframe()` đọc stream `read_only=True` cả 2 sheet Excel bằng `openpyxl` (`525,461 + 541,910 = 1,067,371` dòng), chuẩn hóa kiểu số ID (`489434.0 -> "489434"`).
   - `extract_products_catalog()` lọc mã sản phẩm thật qua `is_non_product_stock_code()`, chọn tên mô tả sạch phổ biến nhất và đơn giá trung vị cho `4,743` SKU $\to$ `products_catalog.csv`.
3. **`LakehouseManager.transform_raw_to_refined_and_partitioned()`** (`src/storage/lakehouse_manager.py:252`):
   - Gọi `cleanse_uci_transactions()` thực hiện 6 bước Veracity $\to$ thu được `1,009,920` dòng sạch.
   - Ghi Tầng 2 (`transactions.parquet`, `9.47 MB`) sắp xếp theo `year, month, StockCode, Invoice`.
   - Ghi Tầng 3 (`year=YYYY/month=MM/`, `10.07 MB`, `25` thư mục tháng) bằng `pyarrow.dataset.write_dataset(..., flavor="hive")`.
4. **`BatchProcessor.run_spark_batch_analytics()`** (`src/batch/batch_processor.py:30`):
   - Đọc Tầng 3 Partitioned Parquet vào Spark DataFrame, tạo temp view `"transactions"` và chạy 4 câu lệnh SQL thuần (`batch_monthly_revenue`, `batch_top_products`, `batch_country_summary`, `batch_rfm_segments` dùng 3 hàm `NTILE(4) OVER (...)`).
5. **`CoPurchaseGraphBuilder.build_from_parquet()`** (`src/pipeline/graph_builder.py:64`):
   - Lọc hóa đơn `Completed`, giữ giỏ có `2 <= basket_size <= 80` (`34,651` giỏ), chia lại `8` partition theo khóa `Invoice`.
   - Tự nối nửa ma trận `a.StockCode < b.StockCode` $\to$ chiếu đối xứng $\to$ tính `confidence`, `lift`, `jaccard`, `edge_weight = co_purchase_count * ln(1 + lift)`.
   - Cắt top-25 cạnh ra mỗi đỉnh làm `full_edges_df` (`73,696` cạnh) và top-12 làm `backbone_edges_df` (`38,375` cạnh), `persist(MEMORY_AND_DISK)` và lưu ra `data/graph/`.
6. **`ProductGraphAnalyzer.run_analytics()`** (`src/analytics/graph_analytics.py:92`):
   - Chạy song song `run_weighted_pagerank_spark()` và `run_weighted_pagerank_csr()`, kiểm tra độ lệch $L_1 < 10^{-7}$ (đo được `2.904e-16`), ghi 15 dòng lịch sử vào `pagerank_convergence`.
   - Chạy GraphFrames `pageRank(maxIter=15)` chuẩn hóa tổng về `1.0` để tính `rank_delta = unweighted_rank - weighted_rank`.
   - Chạy GraphFrames `labelPropagation(maxIter=10)`, tách đỉnh bậc 0 về `-1`, đặt tên cụm bằng `_extract_top_keywords()`.
   - Chạy GraphFrames `g_backbone.find("(a)-[e1]->(b); (b)-[e2]->(c); !(a)-[]->(c)")` kèm `left_anti` join với `full_edges_df` để lấy tối đa 5 gợi ý `cross_sell_score` cao nhất mỗi sản phẩm (`17,601` gợi ý).
7. **`PipelineBenchmarkRunner`** (`src/benchmark/pipeline_benchmark.py:42`):
   - `run_sql_storage_benchmark()`: Đo 4 truy vấn trên Raw CSV vs Unpartitioned Parquet vs Partitioned Parquet (`benchmark_results`).
   - `run_spark_tuning_benchmark()`: Đo 5 pha đồ thị dưới 3 cấu hình `4p Uncached`, `8p Cached`, `32p` (`graph_benchmark_results`).
   - `run_scaling_curve_benchmark()`: Dùng `scale_uci_transactions_for_benchmark()` tạo 3 mốc `250K`, `1.07M`, `3.0M`, đo và ghi so sánh Python CSR vs PySpark (`scaling_benchmark_results`).

---

## 3. Giải Thích Chi Tiết Các Khối Code Trọng Tâm

### 3.1. Vòng lặp `Weighted PageRank` bằng CSR (`src/analytics/weighted_pagerank.py:124-179`)
- `csr = build_csr_weighted_graph(...)`: Sắp xếp danh sách đỉnh, gom cạnh ra của mỗi đỉnh $u$ và chia trọng số từng cạnh cho tổng $W_{\text{out}}(u)$ để lưu vào `norm_weights`. Đỉnh nào không có cạnh ra thì đánh dấu `dangling_mask[u] = True`.
- `dangling_mass = float(pr[csr.dangling_mask].sum())`: Tổng xác suất đang nằm ở các đỉnh treo.
- `edge_flow = np.repeat(pr, csr.out_counts) * csr.norm_weights`: Nhân $PR^{(t)}(u)$ với đúng số lượng cạnh đi ra từ $u$ (`out_counts[u]`) rồi nhân với `norm_weights`.
- `incoming = np.bincount(csr.indices, weights=edge_flow, minlength=n)`: Cộng dồn tất cả luồng `edge_flow` có cùng đỉnh đích `indices[k]` — tương đương phép nhân ma trận thưa $M^T \cdot pr$ mà không cần cài đặt vòng lặp Python lồng nhau.

### 3.2. Vòng lặp `Weighted PageRank` bằng PySpark (`src/analytics/weighted_pagerank.py:183-315`)
- `norm_edges` và `dangling_ids` được tính 1 lần duy nhất trước vòng lặp và gắn `.localCheckpoint(eager=True).persist(StorageLevel.MEMORY_AND_DISK)` để Spark không bao giờ phải chạy lại `CoPurchaseGraphBuilder` trong khi lặp.
- Bên trong vòng `for it in range(1, max_iter + 1)`:
  1. Tính `dangling_mass` bằng `pr_df.join(dangling_ids, on="id").agg(sum("pr"))`.
  2. Tính `incoming_df` bằng `norm_edges.join(pr_df, on="src").groupBy("dst").agg(sum(pr * norm_weight))`.
  3. Left-join `pr_df` với `incoming_df`, áp công thức nhảy ngẫu nhiên + đỉnh treo.
  4. Mỗi `5` vòng (`it % checkpoint_interval == 0`), gọi `next_with_prev.localCheckpoint(eager=True)` để cắt ngắn cây kế hoạch và RDD lineage, đồng thời `unpersist` DataFrame vòng cũ.

### 3.3. Truy vấn SQL `NTILE(4)` RFM (`src/batch/batch_processor.py:124-179`)
- CTE `max_ref`: lấy mốc thời gian mới nhất trong tập `Completed`.
- CTE `customer_rfm`: với mỗi `Customer_ID` khác rỗng, tính `recency_days = DATEDIFF(max_ts, MAX(InvoiceDate))`, `frequency_orders = COUNT(DISTINCT Invoice)`, `monetary_spend = SUM(Line_Total)`.
- CTE `rfm_quartiles`: dùng `NTILE(4)` chia đều khách hàng thành 4 nhóm điểm `1..4` theo từng chiều (`recency_days DESC` để gần nhất nhận điểm 4; `frequency_orders ASC` và `monetary_spend ASC` để mua nhiều/chi cao nhất nhận điểm 4).
- Tổng `r_score + f_score + m_score` (từ 3 đến 12) ánh xạ trực tiếp sang 4 phân khúc (`>=10` Champions, `>=8` Loyal Customers, `>=6` Potential / Recent, `<6` At-Risk / Hibernating).

### 3.4. Giao diện Web Warm Editorial (`src/dashboard/api.py` & `src/dashboard/web/`)
- **Backend (`src/dashboard/api.py`):** FastAPI mở SQLite 3 ở chế độ chỉ-đọc (`file:...?mode=ro`), cung cấp 7 endpoint JSON (`/api/health`, `/api/overview`, `/api/batch`, `/api/graph/summary`, `/api/graph/ego/{product_id}`, `/api/products/search`, `/api/benchmarks`) và phục vụ trực tiếp bundle tĩnh `src/dashboard/web/dist` trên cùng origin (`uvicorn` 1 lệnh duy nhất).
- **Frontend (`src/dashboard/web/src/`):** React 18 + TypeScript + Tailwind CSS + Recharts theo bảng màu **Warm Editorial** (`#FAF9F6`, `#F2EFE9`, `#1C1917`, `#9B2226`, `#2D6A4F`, `#335C67`), font tiếng Việt `Source Serif 4` & `Be Vietnam Pro` đóng gói offline (`@fontsource`), tìm nhanh SKU bằng `Ctrl+K` / `⌘K` (`SkuSearchModal.tsx`), và đồ thị Ego-Network 2 vòng bằng SVG thuần (`EgoNetworkSvg.tsx`) hỗ trợ click nút B/C xoay tâm, soi trọng số khi hover và chế độ trình chiếu toàn màn hình.
