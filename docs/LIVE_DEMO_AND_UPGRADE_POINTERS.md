# SỔ TAY DEMO LIVE (B1-601) & BẢNG ĐỐI CHIẾU NÂNG CẤP SO VỚI EMAIL 09/12

Tài liệu tra cứu nhanh phục vụ buổi bảo vệ 1-1 học phần **IT3150 - Project I** với **TS. Đỗ Tuấn Anh** (`B1-601`, dự kiến `22–24/12/2026`). Chỉ chứa lệnh chạy thực tế, cảnh báo an toàn dữ liệu và bảng đối chiếu số liệu + tọa độ code (`file:symbol:line`) để bạn tự trình bày bằng hiểu biết của chính mình.

---

## PHẦN 1: KỊCH BẢN DEMO LIVE AN TOÀN (OFFLINE-READY TẠI B1-601)

> [!WARNING]
> **Không chạy `scripts/run_pipeline.py` không có biến môi trường ghi đè!**  
> Dòng `scripts/run_pipeline.py:44` gọi `db_client.reset_database()` — sẽ xóa sạch `data/serving_layer.db` hiện tại và chạy lại toàn bộ pipeline + 3 benchmark. Chỉ dùng các lệnh kiểm tra không phá hủy bên dưới (hoặc chuyển hướng sang tệp DB tạm).

### 1.1. Demo Giao diện Web Warm Editorial 4 Tab (60 giây, offline-ready)
```bash
.venv/bin/uvicorn src.dashboard.api:app --host 127.0.0.1 --port 8000
```
Mở `http://127.0.0.1:8000` trên Chrome *(không cần Internet vì font `Source Serif 4` / `Be Vietnam Pro` và bundle tĩnh `src/dashboard/web/dist` đều đã đóng gói sẵn; nếu cổng `8000` đang bận thì đổi `--port 8010`)*:
- **0–15s · Tab 1 (`Tổng quan & Lakehouse`):** KPI `1,067,371` → `1,009,920` dòng sạch, `4,743` SKU, `£20,111,390`, nén `9.36x / 8.80x`, bảng 6 bước Veracity & biểu đồ 3 tầng Snappy.
- **15–30s · Tab 2 (`Doanh thu & RFM`):** Doanh thu 25 tháng (đỉnh `2011-11`), lọc nhanh `Top 5 / Top 10 / Top 20`, UK `85.70%`, Donut RFM `NTILE(4)` (`Champions`: `80.83%`).
- **30–48s · Tab 3 (`Đồ thị & PageRank`):** Nhấn `Tìm SKU... (⌘K / Ctrl+K)` tìm nhanh hoặc chọn mã **`22423`**, trình bày Ego-Network SVG 2 vòng (click nút B/C xoay tâm, nút **`Phóng to đồ thị`** toàn màn hình), bảng 2-Hop Motif (`23174 → 23172` lift `71.07`) và đường cong hội tụ `L₁ = 2.904×10⁻¹⁶`.
- **48–60s · Tab 4 (`Thực nghiệm benchmark`):** Đổi qua lại `Thời gian (s)` / `I/O đọc (MB)` (`281.20x`, `-99.91%`), Spark Tuning (`218.71s → 52.19s`, `4.19x`), Scaling Curve (`250K → 3.0M`: Python `9.37x` vs PySpark `3.98x`).

### 1.2. Kiểm định Code Sạch & Automated Tests (~45 giây)
```bash
.venv/bin/ruff check src tests scripts
.venv/bin/pytest tests/ -v
cd src/dashboard/web && npm run build
```

### 1.3. Demo Cụm Docker 3 Container Spark Standalone (khởi động ~2 giây, không cần Internet)
Image `ecommerce-graph-spark:3.5` và 3 container đã được build và tạo sẵn — tại phòng bảo vệ chỉ cần `start`, **không** cần `build`:
```bash
# 1. Khởi động nhanh cụm 1 spark-master + 2 spark-worker
docker compose -f docker/docker-compose.yml start
docker compose -f docker/docker-compose.yml ps

# 2. Mở Spark Master Web UI xác nhận 2 Worker Alive
#    http://localhost:8085

# 3. Chạy kiểm tra chỉ-đọc (READ-ONLY) bằng GraphFrames 0.8.3 trên spark://spark-master:7077
docker compose -f docker/docker-compose.yml exec -T spark-master bash -c 'cat > /tmp/cluster_smoke.py << "EOF"
from pyspark.sql import SparkSession
from graphframes import GraphFrame
spark = SparkSession.builder.appName("IT3150-Cluster-Demo").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
tx = spark.read.parquet("/opt/spark-apps/data/partitioned/transactions_parquet_partitioned")
v = spark.read.parquet("/opt/spark-apps/data/graph/co_purchase_vertices")
e = spark.read.parquet("/opt/spark-apps/data/graph/co_purchase_edges")
g = GraphFrame(v, e)
print(f"PARQUET_ROWS={tx.count()} | V={v.count()} | E={e.count()} | IN_DEG_NONZERO={g.inDegrees.count()}")
spark.stop()
EOF
/opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  --jars /opt/spark/jars/graphframes-0.8.3-spark3.5-s_2.12.jar /tmp/cluster_smoke.py'

# 4. Tắt gọn sau khi demo xong (giữ nguyên image & container cho lần sau)
docker compose -f docker/docker-compose.yml stop
```
*(Ghi chú: `scripts/submit_cluster_pipeline.sh` đã hỗ trợ truyền cờ CLI như `--skip-benchmark` qua `"$@"`; không chạy script này khi bảo vệ nếu chưa đổi đường dẫn DB đích để bảo toàn `data/serving_layer.db`.)*

---

## PHẦN 2: BẢNG ĐỐI CHIẾU THỰC TẾ — EMAIL KẾ HOẠCH 09/12 VS BẢN BẢO VỆ CUỐI

Nguồn đối chiếu: `project/EMAIL_KE_HOACH_GD2_GUI_THAY_TUAN_ANH.md` (giữ nguyên, bất khả xâm phạm) vs codebase & `data/serving_layer.db` hiện hành.

| Hạng mục | Kế hoạch ban đầu (Email 09/12) | Bản triển khai bảo vệ cuối (thực chạy) | Tọa độ mã nguồn (`file:symbol:line`) |
| :--- | :--- | :--- | :--- |
| **Nguồn dữ liệu** | Dữ liệu sinh giả lập `1,050,000` dòng (`~394,715` giỏ, `2,000` SKU) | **Dữ liệu thật UCI Online Retail II**: `1,067,371` dòng thô (`53,628` hóa đơn, `4,743` SKU hợp lệ) → Veracity 6 bước còn `1,009,920` dòng sạch | `src/ingestion/uci_loader.py:parse_uci_excel_to_dataframe:169` · `src/storage/lakehouse_manager.py:cleanse_uci_transactions:59` |
| **Tầng Lakehouse** | `95.11 MB` CSV → `23.45 MB` Partitioned Parquet | `88.63 MB` Raw CSV → `9.47 MB` Refined Parquet (`9.36x`) → `10.07 MB` Hive `year=/month=/` (`8.80x`, `25` tệp tháng) | `src/storage/lakehouse_manager.py:transform_raw_to_refined_and_partitioned:252` |
| **Phân khúc khách hàng RFM** | `Spark MLlib` (**K-Means**) | **Thuần Spark SQL `NTILE(4)`** (3 hàm cửa sổ `R, F, M` → 4 phân khúc minh bạch; `Champions`: `1,751` KH, `80.83%` doanh thu). Cắt bỏ hoàn toàn MLlib | `src/batch/batch_processor.py:run_spark_batch_analytics:124-179` |
| **Đồ thị đồng mua hàng** | `|V|=2,000`, `|E|=29,549` | `34,651` giỏ `[2, 80]`, Half-Matrix Self-Join, `|V|=4,743`, `|E_full|=73,696` (`top-25`), `|E_backbone|=38,375` (`top-12`) | `src/pipeline/graph_builder.py:build_from_dataframes:88` (join: `:179-203`, top-K: `:233-242`) |
| **Thuật toán xếp hạng** | PageRank mặc định của GraphFrames (không trọng số) | **Tự cài `Weighted PageRank`** (có phân phối đỉnh treo) trên **cả CSR Python/NumPy lẫn PySpark** (sai số đối chứng $L_1 = 2.904 \times 10^{-16}$) + đối chiếu GraphFrames Unweighted PR | `src/analytics/weighted_pagerank.py:run_weighted_pagerank_csr:124` · `:run_weighted_pagerank_spark:183` |
| **Cụm LPA & Motif** | `11` cụm LPA, `10,000` gợi ý 2-Hop Motif | **`187` cụm LPA** (đặt tên bằng từ khóa `_extract_top_keywords`), **`17,601` gợi ý 2-Hop Motif** (lọc thêm `left_anti` với `full_edges_df`) | `src/analytics/graph_analytics.py:_extract_top_keywords:70` · `:_extract_motif_recommendations:413-421` |
| **Serving Layer** | `PostgreSQL / SQLite` | **Thuần SQLite 3** (`sqlite3` stdlib, `data/serving_layer.db`, `14` bảng). Cắt bỏ `PostgreSQL`/`sqlalchemy`/`psycopg2` | `src/serving/db_client.py:ServingDatabaseClient:15` · `sql/init.sql` |
| **Benchmark** | Dual Benchmark (Storage + GraphFrames vs NetworkX) | **3 Benchmark định lượng:** (1) SQL Storage tới `281.20x` (`-99.91% I/O`); (2) Spark Tuning `4p` `218.71s` vs `8p Cached` `52.19s` (`4.19x`) vs `32p` `76.45s`; (3) Scaling `250K → 1.07M → 3.0M` Python `9.37x` vs PySpark `3.98x` | `src/benchmark/pipeline_benchmark.py:run_sql_storage_benchmark:58` · `:run_spark_tuning_benchmark:295` · `:run_scaling_curve_benchmark:420` |
| **Dashboard** | Streamlit 4 Tab (bản cũ có `ui.py`) | **FastAPI + React/Tailwind (Warm Editorial)** 4 tab, Recharts, Ego-Network SVG 2 vòng tương tác, `Ctrl+K` tìm SKU, font `@fontsource` offline (đã gỡ Streamlit/Plotly) | `src/dashboard/api.py:create_app:68` · `src/dashboard/web/src/components/EgoNetworkSvg.tsx` |
| **Kiểm thử** | `pytest` cơ bản | **`18/18` PyTest PASSED** (biên suy biến, parity Spark-CSR, FastAPI `TestClient` + bất biến chỉ-đọc SQLite) + `ruff` 0 lỗi | `tests/` (4 module) |

### Gợi ý 3 câu tự kiểm tra trước khi vào phòng bảo vệ
1. Vì sao cắt bỏ `MLlib K-Means`, `PostgreSQL`, `Kafka/Streaming` lại làm đồ án **mạnh và trung thực hơn** ở góc độ KHMT?
2. Nếu Thầy hỏi *"tại sao dùng `NTILE(4)` thay vì K-Means mà không mất tính phân cụm?"* — điểm đánh đổi về biên cứng vs tâm cụm là gì?
3. Với `Weighted PageRank`, tại sao cả CSR và PySpark đều cần **thu hồi khối lượng đỉnh treo** và **cắt lineage chu kỳ 5 vòng**?
