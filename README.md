# Hệ Thống Data Pipeline Phân Tán & Phân Tích Đồ Thị Đồng Mua Hàng (IT3150 - Project 1)

- **Học phần:** IT3150 - Project I (Kỳ 2026.1) — Trường CNTT&TT (SoICT), Đại học Bách Khoa Hà Nội
- **Sinh viên thực hiện:** Đặng Minh Quân — MSSV: `202416323` (Lớp KHMT IT1 01 - K69)
- **Giảng viên hướng dẫn:** TS. Đỗ Tuấn Anh

Hệ thống xây dựng một **Lakehouse 3 tầng bằng Apache Parquet** trên dữ liệu thực tế **UCI Online Retail II** (`1,067,371` giao dịch tại Vương quốc Anh) kết hợp **Phân tích Đồ thị Đồng mua hàng phân tán** bằng **Apache Spark 3.5.3**, **GraphFrames 0.8.3**, thuật toán tự cài đặt tường minh **Weighted PageRank** (trên cả mảng nén CSR lẫn PySpark DataFrame), lưu tầng phục vụ tại **SQLite 3** (`data/serving_layer.db`) và trực quan hóa qua giao diện web **Warm Editorial** bằng **FastAPI + React/Tailwind** (Recharts & Ego-Network SVG 2 vòng tương tác, font tiếng Việt offline).

---

## 1. Kiến Trúc Tổng Thể & 4 Trụ Cột Công Nghệ

```mermaid
flowchart LR
    A["1. UCI Online Retail II\n1,067,371 rows · 53,628 invoices\n4,743 valid catalog SKUs"] --> B["2. 3-Tier Parquet Lakehouse\n6-Step Veracity Cleansing\nRefined Snappy & Hive year=/month=/"]
    B --> C1["3A. Pure Spark SQL Batch\nMonthly Revenue · Top 20 · Country\nSQL NTILE(4) RFM"]
    B --> C2["3B. Co-Purchase Graph Engine\nHalf-Matrix Self-Join + Weighted PR\nGraphFrames LPA & 2-Hop Motif"]
    C1 --> D["4. SQLite 3 Serving Layer\ndata/serving_layer.db (14 tables)"]
    C2 --> D
    D --> E["5. FastAPI + React/Tailwind Web\nWarm Editorial · Recharts & SVG Ego-Network"]
```

1. **Python 3.10 & Cấu trúc dữ liệu đồ thị cốt lõi:** Mảng nén CSR (`indptr`, `indices`, `norm_weights`), `numpy`, `pandas`, `openpyxl` (cài đặt baseline đơn luồng thuần Python/CSR không phụ thuộc thư viện đồ thị ngoài).
2. **PySpark 3.5.3 (`DataFrame` & `Spark SQL`) + Lưu trữ Apache Parquet 3 tầng:** `pyarrow`, nén `Snappy`, phân vùng Hive `year=/month=/`, cấu hình tương thích OpenJDK 21 (`--add-opens`) và cụm Docker Compose (1 Master + 2 Workers).
3. **GraphFrames 0.8.3 (`graphframes:0.8.3-spark3.5-s_2.12`) + `Weighted PageRank` tự cài đặt:** Cài đặt song song trên CSR & PySpark với sai số đối chứng $L_1 = 2.904 \times 10^{-16}$.
4. **SQLite 3 (`sqlite3` stdlib) + FastAPI & React/Tailwind (Warm Editorial):** Backend chỉ-đọc `src/dashboard/api.py` phục vụ trọn gói bundle tĩnh `src/dashboard/web/dist` (Recharts, Ego-Network SVG 2 vòng tương tác, `Ctrl+K` tìm SKU, font `@fontsource` offline) trên một lệnh duy nhất.

---

## 2. Cấu Trúc Thư Mục Dự Án

```text
├── configs/
│   ├── app_config.yaml                  # Tham số Lakehouse, Spark & Graph Analytics
│   └── spark-defaults.conf              # KryoSerializer, AQE, Checkpoint defaults
├── docker/
│   ├── Dockerfile.spark                 # Apache Spark 3.5.3 + GraphFrames 0.8.3
│   └── docker-compose.yml               # Cụm 3 container: spark-master + 2 workers
├── docs/
│   ├── BAO_CAO_DO_AN_PROJECT_1.md       # Báo cáo đồ án hoàn chỉnh chuẩn SoICT
│   ├── BAO_CAO_DO_AN_PROJECT_1.docx     # Bản Word báo cáo đồ án
│   ├── SLIDE_DECK_PROJECT_1.pptx        # Slide thuyết trình PowerPoint (19 trang)
│   ├── slides_hust_beamer/              # Mã nguồn slide LaTeX Beamer (chuẩn HUST)
│   └── figures/                         # Biểu đồ thực nghiệm & ảnh giao diện
├── hustack/                             # Minh chứng kết quả HUSTack Giai đoạn 1
├── project/                             # Đề cương học phần
├── scripts/
│   ├── run_pipeline.py                  # Orchestrator chạy toàn trình 5 bước + 3 Benchmarks
│   └── submit_cluster_pipeline.sh       # Submit pipeline lên cụm Spark Standalone Docker
├── sql/
│   └── init.sql                         # DDL SQLite 3 khởi tạo 14 bảng Serving Layer
├── src/
│   ├── config.py                        # LakehouseConfig, GraphAnalyticsConfig, DatabaseConfig
│   ├── ingestion/uci_loader.py          # Tải & đọc UCI Online Retail II + scale 250K-3M
│   ├── storage/lakehouse_manager.py     # Làm sạch Veracity 6 bước & Parquet 3 tầng
│   ├── batch/batch_processor.py         # 4 truy vấn thuần Spark SQL + NTILE(4) RFM
│   ├── pipeline/graph_builder.py        # CoPurchaseGraphBuilder (Half-Matrix Self-Join + Backbone)
│   ├── analytics/
│   │   ├── weighted_pagerank.py         # Tự cài Weighted PageRank trên CSR & PySpark
│   │   └── graph_analytics.py           # Weighted PR + GraphFrames PR, LPA, 2-Hop Motif
│   ├── benchmark/pipeline_benchmark.py  # 3 Benchmark (SQL Storage, Spark Tuning, Scaling)
│   ├── serving/db_client.py             # Client SQLite 3 thuần (sqlite3)
│   ├── utils/                           # SparkSession Manager (OpenJDK 21 flags) & Logger
│   └── dashboard/
│       ├── api.py                       # Backend FastAPI chỉ-đọc (SQLite ?mode=ro) + static SPA
│       └── web/                         # React + TS + Tailwind + Recharts + Ego-Network SVG (offline fonts)
└── tests/                               # 18 bài test PyTest (Unit, Parity, Integration, FastAPI TestClient)
```

---

## 3. Kết Quả Thực Nghiệm Thực Tế (1,067,371 Dòng UCI Online Retail II)

Toàn bộ kết quả đo đạc thực tế được lưu tại `data/serving_layer.db`:

### 3.1. Lakehouse Veracity, Nén Lưu Trữ & SQL Benchmark
- **Làm sạch Veracity (6 bước):** `1,067,371` dòng thô (`53,628` hóa đơn) $\to$ gắn nhãn `19,494` đơn hủy `'C...'`, loại `5,881` mã phí kế toán/bưu phí, loại `6,167` dòng `Price <= 0`, chuẩn hóa `59,863` mô tả, gộp `45,403` dòng trùng `(Invoice, StockCode)` $\to$ còn **`1,009,920` dòng sạch**.
- **Nén lưu trữ 3 tầng:** Raw CSV `88.63 MB` $\to$ Refined Parquet Snappy `9.47 MB` (**`9.36x`**) $\to$ Hive-Partitioned Parquet (`year=/month=/`, `25` thư mục tháng) `10.07 MB` (**`8.80x`**).
- **SQL Storage Benchmark (`Partitioned Parquet` vs `Raw CSV`):**

| Truy vấn | Raw CSV | Unpartitioned Parquet | Partitioned Parquet | Speedup (Part.) | Giảm I/O |
|---|---:|---:|---:|---:|---:|
| `Q1_Peak_Season_Filter` | 0.8602s (`88.625 MB`) | 0.0232s (`3.442 MB`) | **0.0031s** (`0.273 MB`) | **277.09x** | **99.69%** |
| `Q2_Country_Q4_Revenue` | 0.8071s (`88.625 MB`) | 0.0383s (`1.734 MB`) | **0.0124s** (`0.286 MB`) | **65.27x** | **99.68%** |
| `Q3_Dec_Top_Products_Join` | 0.8360s (`88.625 MB`) | 0.0198s (`1.840 MB`) | **0.0097s** (`0.090 MB`) | **86.23x** | **99.90%** |
| `Q4_UK_Wholesale_Point` | 0.7932s (`88.625 MB`) | 0.0166s (`1.187 MB`) | **0.0028s** (`0.078 MB`) | **281.20x** | **99.91%** |

### 3.2. Phân Tích Lô Thuần Spark SQL & Đồ Thị Đồng Mua Hàng
- **Batch SQL (`25` tháng `2009-12` $\to$ `2011-12`):** `39,516` đơn hoàn tất, tổng doanh thu **`£20,111,390.19`** (`85.70%` từ UK), top 1 là `22423 REGENCY CAKESTAND 3 TIER` (`£344,563.25`). Phân khúc `NTILE(4)` RFM trên `5,852` khách hàng định danh cho thấy nhóm `Champions` (`1,751` khách) tạo ra **`80.83%`** doanh thu (`£14.09M`).
- **Đồ thị Đồng mua hàng & Weighted PageRank:** `ValidBaskets = 34,651` (`2 <= |B| <= 80`), `|V| = 4,743`, `|E_full| = 73,696`, `|E_backbone| = 38,375`, **`187` cụm LPA**, **`17,601` gợi ý 2-Hop Motif**. Tự cài đặt `Weighted PageRank` bảo toàn tổng xác suất **`1.0`** qua 15 vòng lặp với độ lệch giữa PySpark và CSR là **`2.904e-16`**.

### 3.3. Spark Tuning & Scaling Curve (`250K -> 1.07M -> 3.0M` dòng)

| Cấu hình Spark Tuning | Build (s) | GF PageRank (s) | Weighted PR (s) | LPA (s) | Motif (s) | Tổng (s) |
|---|---:|---:|---:|---:|---:|---:|
| `Uncached (4 Partitions)` | 42.4192 | 29.1036 | 46.5550 | 1.3002 | 99.3282 | 218.7061 |
| `Cached MEMORY_AND_DISK (8 Partitions)` | **35.9381** | **3.0797** | **5.4384** | 2.6544 | **5.0843** | **52.1949** |
| `Over-Partitioned (32 Partitions)` | 43.5065 | 10.4713 | 8.8690 | 8.0528 | 5.5460 | 76.4456 |

| Mốc quy mô | Single-Thread Python (Pandas + CSR) | Hệ số tăng | Distributed PySpark (8p + Cache) | Hệ số tăng |
|---|---:|---:|---:|---:|
| `250K` (`233,866` clean) | **0.6864s** (`697 MB` RAM) | 1.00x | 14.3582s | 1.00x |
| `1.07M (UCI Raw)` (`992,069` clean) | **3.4445s** (`1,319 MB` RAM) | 5.02x | 33.5693s | 2.34x |
| `3.0M` (`2,789,183` clean) | **6.4315s** (`2,119 MB` RAM) | **9.37x** | 57.1703s | **3.98x** |

---

## 4. Hướng Dẫn Khởi Chạy

```bash
# 1. Kiểm thử tự động (18 tests) & linter
.venv/bin/pytest tests/ -v
.venv/bin/ruff check src tests scripts

# 2. Chạy toàn bộ pipeline UCI Online Retail II + 3 Benchmarks
.venv/bin/python scripts/run_pipeline.py

# 3. Khởi động giao diện web Warm Editorial (FastAPI phục vụ bản build tĩnh offline)
.venv/bin/uvicorn src.dashboard.api:app --host 127.0.0.1 --port 8000
```

> **Lưu ý an toàn:** `scripts/run_pipeline.py` gọi `reset_database()` ở đầu hàm để chạy lại toàn trình từ đầu. Khi chỉ muốn xem kết quả có sẵn trên `data/serving_layer.db`, chỉ cần chạy lệnh số 3 (FastAPI mở SQLite ở chế độ chỉ-đọc `?mode=ro`).

---

## 5. Minh Họa Kiến Trúc & Giao Diện

![Kiến trúc 5 tầng](docs/figures/fig01_architecture_5tier.png)

![Tab Lakehouse & Veracity](docs/figures/ui_tab1_lakehouse.png)

![Tab Ego-Network 2 vòng](docs/figures/ui_tab3_ego_network.png)

---

## 6. Giấy Phép

Dự án được phát hành theo giấy phép [MIT License](LICENSE). Bộ dữ liệu **UCI Online Retail II** thuộc nguồn công khai của [UCI Machine Learning Repository](https://archive.ics.uci.edu/dataset/502/online+retail+ii).
