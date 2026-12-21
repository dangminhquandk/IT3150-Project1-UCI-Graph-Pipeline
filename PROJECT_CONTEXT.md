# BỐI CẢNH VÀ ĐẶC TẢ ĐỒ ÁN PROJECT I (IT3150)

**Học phần:** IT3150 - Project I | **Kỳ học:** 2026.1 (Kỳ 5)
**Sinh viên thực hiện:** Đặng Minh Quân — MSSV: `202416323` (KHMT IT1 01 - K69)
**Giảng viên hướng dẫn:** TS. Đỗ Tuấn Anh (`anhdt@soict.hust.edu.vn`, P601-B1)
**Đơn vị:** Trường Công nghệ Thông tin & Truyền thông (SoICT) - Đại học Bách Khoa Hà Nội (HUST)

---

## 1. Mục Tiêu Môn Học & Ánh Xạ Chuẩn Đầu Ra (CLOs)

| Mã CĐR | Nội dung chuẩn đầu ra | Ánh xạ triển khai trong Đề tài |
| :--- | :--- | :--- |
| **CLO1** | Cài đặt các cấu trúc dữ liệu & giải thuật cốt lõi bằng ngôn ngữ lập trình phổ biến. | Đồ thị đồng mua hàng $G=(V, E)$ & Backbone $G_b$; mảng nén CSR; tự cài đặt `Weighted PageRank` (CSR & PySpark) kết hợp GraphFrames LPA và 2-Hop Motif `(a)-[e1]->(b); (b)-[e2]->(c); !(a)-[]->(c)`. |
| **CLO2** | Sử dụng ngôn ngữ & công cụ hiện đại xây dựng ứng dụng phần mềm hoàn chỉnh. | Python 3.10, PySpark 3.5.3, GraphFrames 0.8.3, Lakehouse Parquet/Snappy 3 tầng, SQLite 3 (`data/serving_layer.db`), FastAPI + React/Tailwind (`src/dashboard/api.py`, `src/dashboard/web/`) & Docker Compose (1 Master, 2 Workers). |
| **CLO3** | Viết báo cáo kỹ thuật, thuyết trình và đánh giá hiệu năng hệ thống. | 3 thực nghiệm Benchmark: SQL Storage (CSV vs Parquet/Partitioned), Spark Partition/Cache Tuning (`4p Uncached`, `8p Cached`, `32p`), và Scaling Curve `250K -> 1.07M -> 3.0M`. |
| **CLO4** | Khả năng tự học, nghiên cứu và làm chủ công nghệ mới. | Xử lý dữ liệu bẩn thực tế UCI Online Retail II, tối ưu phân vùng/caching `MEMORY_AND_DISK`, cắt ngắn RDD lineage bằng `localCheckpoint`. |

---

## 2. Thông Tin Đề Tài & Tập Dữ Liệu Thực Tế

- **Tên đề tài:** Xây dựng Data Pipeline phân tán phục vụ xử lý và phân tích dữ liệu mạng lưới quy mô lớn (sử dụng Apache Spark & GraphFrames) — *Ứng dụng trên mạng lưới đồng mua hàng Thương mại điện tử thực tế (UCI Online Retail II)*.
- **Quy mô dữ liệu thực tế:** `1,067,371` dòng giao dịch (`53,628` hóa đơn, `4,743` mã SKU hợp lệ từ `12/2009` đến `12/2011`), sau làm sạch Veracity 6 bước còn `1,009,920` dòng sạch (`992,069` Completed + `17,851` Cancelled).

---

## 3. Tiến Độ & Tài Liệu Học Thuật

- [x] **Giai đoạn 1 (Tuần 1 - Tuần 8):** Hoàn thành toàn bộ bài tập giải thuật & cấu trúc dữ liệu trên hệ thống HUSTack (`hustack/`).
- [x] **Giai đoạn 2 - Bước 1:** Chuẩn hóa bộ nạp UCI Online Retail II (`src/ingestion/uci_loader.py`), Lakehouse 3 tầng Parquet/Snappy (`88.63 MB` CSV $\to$ `9.47 MB` Refined / `10.07 MB` Partitioned).
- [x] **Giai đoạn 2 - Bước 2:** Hoàn thiện Batch Processing thuần Spark SQL (`£20,111,390.19` doanh thu, 4 nhóm RFM `NTILE(4)` với Champions chiếm `80.83%`).
- [x] **Giai đoạn 2 - Bước 3:** Triển khai `CoPurchaseGraphBuilder` (`34,651` giỏ `[2, 80]`, `|V|=4,743`, `|E_full|=73,696`, `|E_backbone|=38,375`), `Weighted PageRank` CSR vs Spark (`L1 diff = 2.904e-16`), LPA (`187` cụm), và 2-Hop Motif (`17,601` gợi ý).
- [x] **Giai đoạn 2 - Bước 4:** Hoàn thành 3 Benchmark (`Q4` speedup `281.20x`; Spark `8p Cached` `52.19s` vs `218.71s` Uncached; Scaling `250K -> 3.0M`: Python `9.37x` vs PySpark `3.98x`), `18/18` PyTest và giao diện web Warm Editorial (**FastAPI + React/Tailwind + Recharts + SVG Ego-Network**, offline fonts).
- [x] **Giai đoạn 2 - Bước 5:** Hoàn thiện trọn bộ tài liệu báo cáo, slide, 20 câu hỏi vấn đáp và bản đồ giải phẫu codebase trong `docs/`.
