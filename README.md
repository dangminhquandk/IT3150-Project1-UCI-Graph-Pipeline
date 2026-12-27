<div align="center">

# Distributed Lakehouse & Co-Purchase Graph Analytics Pipeline

**IT3150 — Project I (Kỳ 2026.1) · Trường CNTT&TT (SoICT), Đại học Bách Khoa Hà Nội**

[![CI](https://github.com/dangminhquandk/IT3150-Project1-UCI-Graph-Pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/dangminhquandk/IT3150-Project1-UCI-Graph-Pipeline/actions/workflows/ci.yml)
![Python 3.10](https://img.shields.io/badge/Python-3.10-3776AB?logo=python&logoColor=white)
![Apache Spark 3.5.3](https://img.shields.io/badge/Apache%20Spark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![GraphFrames 0.8.3](https://img.shields.io/badge/GraphFrames-0.8.3-9B2226)
![Parquet Snappy](https://img.shields.io/badge/Parquet-Snappy-2D6A4F)
[![License: MIT](https://img.shields.io/badge/License-MIT-003366.svg)](LICENSE)

**Sinh viên thực hiện:** Đặng Minh Quân — MSSV: `202416323` (KHMT IT1 01 - K69) · **GVHD:** TS. Đỗ Tuấn Anh

[Kiến trúc](#1-kiến-trúc-tổng-thể--4-trụ-cột-công-nghệ) · [Kết quả](#3-kết-quả-thực-nghiệm-thực-tế-1067371-dòng-uci-online-retail-ii) · [Lưu ý phương pháp](#34-lưu-ý-phương-pháp-luận--giới-hạn-thực-nghiệm) · [Khởi chạy](#4-hướng-dẫn-khởi-chạy) · [API](#5-endpoint-api-chỉ-đọc) · [Giao diện](#6-minh-họa-kiến-trúc--giao-diện) · [Trích dẫn](#7-trích-dẫn--giấy-phép)

</div>

---

Hệ thống xây dựng một **Lakehouse 3 tầng bằng Apache Parquet** trên dữ liệu thực tế **UCI Online Retail II** (`1,067,371` giao dịch tại Vương quốc Anh, `12/2009 – 12/2011`) kết hợp **phân tích đồ thị đồng mua hàng phân tán** bằng **Apache Spark 3.5.3**, **GraphFrames 0.8.3**, thuật toán tự cài đặt tường minh **Weighted PageRank** (trên cả mảng nén CSR lẫn PySpark DataFrame), lưu tầng phục vụ tại **SQLite 3** (`data/serving_layer.db`, `14` bảng có khóa chính) và trực quan hóa qua giao diện web **FastAPI + React** (chạy hoàn toàn offline).

---

## 1. Kiến Trúc Tổng Thể & 4 Trụ Cột Công Nghệ

```mermaid
flowchart LR
    A["1. UCI Online Retail II\n1,067,371 rows · 53,628 invoices\n4,743 valid catalog SKUs"] --> B["2. 3-Tier Parquet Lakehouse\n6-Step Veracity Cleansing\nRefined Snappy & Hive year=/month=/"]
    B --> C1["3A. Pure Spark SQL Batch\nMonthly Revenue · Top 20 · Country\nSQL NTILE(4) RFM"]
    B --> C2["3B. Co-Purchase Graph Engine\nHalf-Matrix Self-Join + Weighted PR\nGraphFrames LPA & 2-Hop Motif"]
    C1 --> D["4. SQLite 3 Serving Layer\ndata/serving_layer.db (14 tables, PK)"]
    C2 --> D
    D --> E["5. FastAPI + React Web\nRead-only ?mode=ro · Recharts & SVG Ego-Network"]
```

1. **Python 3.10 & Cấu trúc dữ liệu đồ thị cốt lõi:** Mảng nén CSR (`indptr`, `indices`, `norm_weights`), `numpy`, `pandas`, `openpyxl` (baseline đơn luồng thuần Python/CSR không phụ thuộc thư viện đồ thị ngoài).
2. **PySpark 3.5.3 (`DataFrame` & `Spark SQL`) + Lưu trữ Apache Parquet 3 tầng:** `pyarrow`, nén `Snappy`, phân vùng Hive `year=/month=/`, cấu hình tương thích OpenJDK 17/21 (`--add-opens`) và tùy chọn Docker Compose (1 Master + 2 Workers).
3. **GraphFrames 0.8.3 (`graphframes:0.8.3-spark3.5-s_2.12`) + `Weighted PageRank` tự cài đặt:** Cài đặt song song trên CSR & PySpark với sai số đối chứng $L_1 = 2.904 \times 10^{-16}$.
4. **SQLite 3 (`sqlite3` stdlib) + FastAPI & React:** Backend chỉ-đọc `src/dashboard/api.py` phục vụ trọn gói bundle tĩnh `src/dashboard/web/dist` (Recharts, Ego-Network SVG 2 vòng tương tác, `Ctrl+K` tìm SKU, font offline) trên một lệnh duy nhất.

---

## 2. Cấu Trúc Thư Mục Dự Án

```text
├── .github/workflows/ci.yml             # CI tự động: Ruff, PyTest (Spark/JDK 17) & TypeScript
├── configs/
│   ├── app_config.yaml                  # Tham số Lakehouse, Spark & Graph Analytics
│   └── spark-defaults.conf              # KryoSerializer, AQE, Checkpoint defaults
├── docker/
│   ├── Dockerfile.spark                 # Apache Spark 3.5.3 + GraphFrames 0.8.3
│   └── docker-compose.yml               # Cụm 3 container tùy chọn: spark-master + 2 workers
├── docs/
│   ├── BAO_CAO_DO_AN_PROJECT_1.md       # Báo cáo đồ án hoàn chỉnh chuẩn SoICT
│   ├── BAO_CAO_DO_AN_PROJECT_1.docx     # Bản Word báo cáo đồ án
│   ├── SLIDE_DECK_PROJECT_1.pptx        # Slide thuyết trình PowerPoint (19 trang)
│   ├── slides_hust_beamer/              # Mã nguồn slide LaTeX Beamer (chuẩn HUST)
│   └── figures/                         # Biểu đồ thực nghiệm & ảnh giao diện
├── hustack/                             # Minh chứng kết quả HUSTack Giai đoạn 1
├── project/                             # Đề cương học phần IT3150
├── scripts/
│   ├── run_pipeline.py                  # Orchestrator chạy toàn trình 5 bước + 3 Benchmarks
│   └── submit_cluster_pipeline.sh       # Submit pipeline lên cụm Spark Standalone Docker
├── sql/init.sql                         # DDL SQLite 3 khởi tạo 14 bảng Serving Layer (có PK)
├── src/
│   ├── config.py                        # LakehouseConfig, GraphAnalyticsConfig, DatabaseConfig
│   ├── ingestion/uci_loader.py          # Tải & đọc UCI Online Retail II + scale 250K–3M
│   ├── storage/lakehouse_manager.py     # Làm sạch Veracity 6 bước & Parquet 3 tầng
│   ├── batch/batch_processor.py         # 4 truy vấn thuần Spark SQL + NTILE(4) RFM
│   ├── pipeline/graph_builder.py        # CoPurchaseGraphBuilder (Half-Matrix Self-Join + Backbone)
│   ├── analytics/
│   │   ├── weighted_pagerank.py         # Tự cài Weighted PageRank trên CSR & PySpark
│   │   └── graph_analytics.py           # Weighted PR + GraphFrames PR, LPA, 2-Hop Motif
│   ├── benchmark/pipeline_benchmark.py  # 3 Benchmark (SQL Storage, Spark Tuning, Scaling)
│   ├── serving/db_client.py             # Client SQLite 3 thuần (bảo toàn PRIMARY KEY)
│   ├── utils/                           # SparkSession Manager & Logger
│   └── dashboard/
│       ├── api.py                       # Backend FastAPI chỉ-đọc (SQLite ?mode=ro) + static SPA
│       └── web/                         # React + TypeScript + Recharts + Ego-Network SVG
├── tests/                               # 18 bài test PyTest (Unit, Parity, Integration, FastAPI)
├── CITATION.cff                         # Metadata trích dẫn chuẩn GitHub
└── LICENSE                              # Giấy phép MIT
```

---

## 3. Kết Quả Thực Nghiệm Thực Tế (1,067,371 Dòng UCI Online Retail II)

Toàn bộ kết quả đo đạc thực tế được lưu tại `data/serving_layer.db`:

### 3.1. Lakehouse Veracity, Nén Lưu Trữ & SQL Benchmark
- **Làm sạch Veracity (6 bước):** `1,067,371` dòng thô (`53,628` hóa đơn) → gắn nhãn `19,494` đơn hủy `'C...'`, loại `5,881` mã phí kế toán/bưu phí, loại `6,167` dòng `Price <= 0`, chuẩn hóa `59,863` mô tả, gộp `45,403` dòng trùng `(Invoice, StockCode)` → còn **`1,009,920` dòng sạch** (`992,069` Completed + `17,851` Cancelled).
- **Nén lưu trữ 3 tầng:** Raw CSV `88.63 MB` → Refined Parquet Snappy `9.47 MB` (**`9.36x`**) → Hive-Partitioned Parquet (`year=/month=/`, `25` thư mục tháng) `10.07 MB` (**`8.80x`**).

| Truy vấn | Raw CSV | Unpartitioned Parquet | Partitioned Parquet | Speedup (Part.) | Giảm I/O |
|---|---:|---:|---:|---:|---:|
| `Q1_Peak_Season_Filter` | 0.8602s (`88.625 MB`) | 0.0232s (`3.442 MB`) | **0.0031s** (`0.273 MB`) | **277.09x** | **99.69%** |
| `Q2_Country_Q4_Revenue` | 0.8071s (`88.625 MB`) | 0.0383s (`1.734 MB`) | **0.0124s** (`0.286 MB`) | **65.27x** | **99.68%** |
| `Q3_Dec_Top_Products_Join` | 0.8360s (`88.625 MB`) | 0.0198s (`1.840 MB`) | **0.0097s** (`0.090 MB`) | **86.23x** | **99.90%** |
| `Q4_UK_Wholesale_Point` | 0.7932s (`88.625 MB`) | 0.0166s (`1.187 MB`) | **0.0028s** (`0.078 MB`) | **281.20x** | **99.91%** |

### 3.2. Phân Tích Lô Thuần Spark SQL & Đồ Thị Đồng Mua Hàng
- **Batch SQL (`25` tháng `2009-12` → `2011-12`):** `39,516` đơn hoàn tất, tổng doanh thu **`£20,111,390.19`** (`85.70%` từ UK), top 1 là `22423 REGENCY CAKESTAND 3 TIER` (`£344,563.25`). Phân khúc `NTILE(4)` RFM trên `5,852` khách hàng định danh (`£17.43M`) cho thấy nhóm `Champions` (`1,751` khách) tạo ra **`80.83%`** doanh thu (`£14.09M`).
- **Đồ thị Đồng mua hàng & Weighted PageRank:** `ValidBaskets = 34,651` (`2 <= |B| <= 80`), `|V| = 4,743`, `|E_full| = 73,696`, `|E_backbone| = 38,375`, **`187` cụm LPA**, **`17,601` gợi ý 2-Hop Motif**. Tự cài đặt `Weighted PageRank` bảo toàn tổng xác suất **`1.0`** qua 15 vòng lặp với độ lệch giữa PySpark và CSR là **`2.904e-16`**.

### 3.3. Spark Tuning & Scaling Curve (`250K → 1.07M → 3.0M` dòng)

| Cấu hình Spark Tuning | Build (s) | GF PageRank (s) | Weighted PR (s) | LPA (s) | Motif (s) | Tổng (s) |
|---|---:|---:|---:|---:|---:|---:|
| `Uncached (4 Partitions)` | 42.4192 | 29.1036 | 46.5550 | **1.3002** | 99.3282 | 218.7061 |
| `Cached MEMORY_AND_DISK (8 Partitions)` | **35.9381** | **3.0797** | **5.4384** | 2.6544 | **5.0843** | **52.1949** |
| `Over-Partitioned (32 Partitions)` | 43.5065 | 10.4713 | 8.8690 | 8.0528 | 5.5460 | 76.4456 |

| Mốc quy mô | Single-Thread Python (Pandas + CSR) | Hệ số tăng | Distributed PySpark (8p + Cache) | Hệ số tăng |
|---|---:|---:|---:|---:|
| `250K` (`233,866` clean) | **0.6864s** (`697 MB` RAM) | 1.00x | 14.3582s (`75.8 MB` Driver RSS*) | 1.00x |
| `1.07M (UCI Raw)` (`992,069` clean) | **3.4445s** (`1,319 MB` RAM) | 5.02x | 33.5693s (`74.5 MB` Driver RSS*) | 2.34x |
| `3.0M` (`2,789,183` clean) | **6.4315s** (`2,119 MB` RAM) | **9.37x** | 57.1703s (`79.0 MB` Driver RSS*) | **3.98x** |

### 3.4. Lưu Ý Phương Pháp Luận & Giới Hạn Thực Nghiệm
- **SQL Storage Benchmark:** Tốc độ `65–281x` phản ánh hiệu quả tổng hợp của toàn kiến trúc Lakehouse — CSV thô phải parse chuỗi ngày `InvoiceDate` chưa làm sạch, còn Parquet đã làm sạch và tách sẵn `year`/`month`.
- **Refined Parquet có 1 Row Group (`1,009,920` dòng):** Tầng 2 tăng tốc nhờ *Column Projection + nén Snappy/Dictionary + PyArrow C++*; *Partition Pruning* thực sự diễn ra tại tầng 3 (`Hive` 25 thư mục tháng).
- **Scaling Curve giữ cố định `|V| = 4,743`:** Do nhân bản hóa đơn không tăng số SKU nên pha PageRank gần đi ngang; cột `Driver RSS*` đo bằng `psutil` trên tiến trình Python Driver, không bao gồm heap của JVM Executor tách riêng (cấu hình thực tế trên 1 máy local).
- **Pha `LPA` ở `4p` nhanh hơn `8p`/`32p`:** Trên đồ thị nhỏ `4,743` đỉnh, chi phí lập lịch task và shuffle mỗi superstep của Spark tăng nhanh theo số partition.

---

## 4. Hướng Dẫn Khởi Chạy

```bash
# 1. Kiểm thử tự động (18 tests) & linter
.venv/bin/pytest tests/ -v
.venv/bin/ruff check src tests scripts

# 2. Chạy lại toàn bộ pipeline UCI Online Retail II + 3 Benchmarks
.venv/bin/python scripts/run_pipeline.py

# 3. Khởi động giao diện web (FastAPI phục vụ bản build tĩnh offline)
.venv/bin/uvicorn src.dashboard.api:app --host 127.0.0.1 --port 8000
```

> **Lưu ý an toàn:** `scripts/run_pipeline.py` gọi `reset_database()` ở đầu hàm để xóa và nạp lại toàn bộ `data/serving_layer.db`. Khi chỉ muốn xem kết quả có sẵn, chỉ chạy lệnh số 3 (FastAPI mở SQLite ở chế độ chỉ-đọc `?mode=ro`).

---

## 5. Endpoint API Chỉ-Đọc

Backend [`src/dashboard/api.py`](src/dashboard/api.py) mở kết nối SQLite ở chế độ `?mode=ro` và cung cấp 7 endpoint JSON cùng bundle tĩnh SPA tại `/`:

| Method | Endpoint | Mô tả |
|---|---|---|
| `GET` | `/api/health` | Kiểm tra tình trạng kết nối và `14` bảng SQLite |
| `GET` | `/api/overview` | Thống kê tổng quan Lakehouse, Veracity 6 bước & dung lượng lưu trữ |
| `GET` | `/api/batch` | Doanh thu theo tháng, Top 20 sản phẩm, quốc gia & RFM `NTILE(4)` |
| `GET` | `/api/graph/summary` | Tổng quan đồ thị, Weighted vs Unweighted PageRank, cụm LPA & hội tụ $L_1$ |
| `GET` | `/api/graph/ego/{product_id}` | Mạng lưới Ego-Network 2 vòng quanh một SKU & gợi ý 2-Hop Motif |
| `GET` | `/api/products/search` | Tìm nhanh SKU theo mã hoặc tên sản phẩm (`Ctrl+K` / `⌘K`) |
| `GET` | `/api/benchmarks` | Dữ liệu 3 thực nghiệm: SQL Storage, Spark Tuning & Scaling Curve |

---

## 6. Minh Họa Kiến Trúc & Giao Diện

<p align="center">
  <img src="docs/figures/fig01_architecture_5tier.png" alt="Kiến trúc 5 tầng" width="95%" />
</p>

| Tab 1 — Lakehouse & Veracity 6 bước | Tab 2 — Doanh thu 25 tháng & RFM `NTILE(4)` |
|---|---|
| ![Tab 1 Lakehouse](docs/figures/ui_tab1_lakehouse.png) | ![Tab 2 Batch RFM](docs/figures/ui_tab2_batch_rfm.png) |

| Tab 3 — Ego-Network SVG 2 vòng & Hội tụ $L_1$ | Tab 4 — 3 Thực nghiệm Benchmark |
|---|---|
| ![Tab 3 Ego-Network](docs/figures/ui_tab3_ego_network.png) | ![Tab 4 Benchmarks](docs/figures/ui_tab4_benchmarks.png) |

---

## 7. Trích Dẫn & Giấy Phép

Nếu bạn tham khảo mã nguồn hoặc bộ dữ liệu, xem metadata chuẩn tại [CITATION.cff](CITATION.cff) (GitHub tự hiển thị nút **Cite this repository** ở thanh bên phải).

**Nguồn dữ liệu:**
> Chen, D. (2012). *Online Retail II* [Dataset]. UCI Machine Learning Repository. https://doi.org/10.24432/C5CG6D

**Giấy phép:** Dự án được phát hành theo giấy phép [MIT License](LICENSE).
