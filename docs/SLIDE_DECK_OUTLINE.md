# KỊCH BẢN SLIDE BẢO VỆ ĐỒ ÁN (12 SLIDE — 10 PHÚT THUYẾT TRÌNH)

- **Học phần:** IT3150 - Project I (Kỳ 2026.1) — Trường CNTT&TT (SoICT), ĐHBK Hà Nội
- **Sinh viên:** Đặng Minh Quân — MSSV: `202416323` (KHMT IT1 01 - K69)
- **Giảng viên hướng dẫn:** TS. Đỗ Tuấn Anh (`anhdt@soict.hust.edu.vn`)

---

## Slide 1: Trang Bìa & Định Vị Chuẩn Đầu Ra
- **Nội dung trên slide:**
  - Tên đề tài: *Xây dựng Data Pipeline phân tán phục vụ xử lý và phân tích dữ liệu mạng lưới quy mô lớn (Apache Spark & GraphFrames)* — Ứng dụng trên mạng lưới đồng mua hàng **UCI Online Retail II**.
  - Thông tin SV & GVHD + Bảng ánh xạ nhanh `CLO1` (Cấu trúc CSR & Weighted PageRank) — `CLO2` (PySpark + Parquet + SQLite + FastAPI/React) — `CLO3` (3 Benchmark thực nghiệm).
- **Minh họa:** Logo HUST/SoICT + tóm tắt 4 trụ cột công nghệ (Python/CSR, PySpark 3.5.3/Parquet, GraphFrames 0.8.3, SQLite 3 + FastAPI/React).
- **Lời nói (~35s):** *"Em xin kính chào Thầy. Hôm nay em trình bày đồ án Project 1 xây dựng Data Pipeline phân tán và phân tích mạng lưới đồng mua hàng trên dữ liệu thương mại điện tử thực tế UCI Online Retail II hơn 1 triệu dòng, tập trung vào tổ chức lưu trữ Lakehouse, tự cài đặt Weighted PageRank kết hợp GraphFrames và thực nghiệm đánh giá hiệu năng."*

---

## Slide 2: Bài Toán & Bộ Dữ Liệu Thực Tế UCI Online Retail II
- **Nội dung trên slide:**
  - Bài toán: Khai phá sản phẩm dẫn dắt, cụm sinh thái hàng hóa và gợi ý bán chéo bắc cầu từ nhật ký hóa đơn lớn.
  - Dữ liệu thật **UCI Online Retail II (`12/2009 – 12/2011`)**: `1,067,371` dòng, `53,628` hóa đơn, `4,743` mã SKU hợp lệ tại Anh & 42 quốc gia.
  - Thách thức thực tế: Dữ liệu bẩn (đơn hủy `C...`, phí `POST`/`BANK CHARGES`, giá `<= 0`, gộp dòng trùng) + bùng nổ cạnh $O(k^2)$ ở giỏ bán buôn.
- **Minh họa:** Card số liệu tổng quan (`1,067,371` rows, `4,743` SKUs, `£20.11M` gross revenue).
- **Lời nói (~45s):** *"Thay vì dùng dữ liệu giả lập, em tải và xử lý trực tiếp bộ UCI Online Retail II gồm 1,067,371 dòng giao dịch thật tại Anh. Dữ liệu thật đặt ra các bài toán kỹ thuật thực chất như tách đơn hủy có tiền tố 'C', loại mã phí bưu điện và chặn hiện tượng một đơn bán buôn tạo clique nhiễu."*

---

## Slide 3: Kiến Trúc Tổng Thể 5 Tầng (Tech Stack Vừa Tầm)
- **Nội dung trên slide:**
  - Sơ đồ luồng dữ liệu: `UCI Raw (88.63 MB)` $\to$ `Parquet Lakehouse 3 tầng (10.07 MB)` $\to$ `Spark SQL Batch & Graph Pipeline` $\to$ `SQLite 3 (14 bảng)` $\to$ `FastAPI + React/Tailwind Web (Warm Editorial)`.
  - Cụm phân tán Docker Compose: 1 `spark-master` + 2 `spark-worker` (`configs/spark-defaults.conf`, OpenJDK 21 `--add-opens`).
- **Minh họa:** Sơ đồ kiến trúc Pipeline (`mermaid` xuất ảnh).
- **Lời nói (~45s):** *"Hệ thống gồm 5 tầng gọn sạch: tầng Ingestion tải Excel UCI, tầng Lakehouse nén Parquet Snappy và phân vùng Hive theo tháng, hai nhánh xử lý song song bằng thuần Spark SQL và Đồ thị đồng mua hàng, đẩy kết quả ra SQLite 3 chỉ-đọc để phục vụ trực tiếp cho giao diện web FastAPI và React 4 tab."*

---

## Slide 4: Quy Trình Làm Sạch Veracity 6 Bước & Lưu Trữ Parquet 3 Tầng
- **Nội dung trên slide:**
  - Bảng tóm tắt 6 bước (`data_quality_report`): gắn nhãn `19,494` đơn hủy `'C...'`, loại `5,881` phí kế toán/bưu phí, loại `6,167` dòng `Price <= 0`, chuẩn hóa `59,863` mô tả, gộp `45,403` dòng trùng `(Invoice, StockCode)` $\to$ còn **`1,009,920` dòng sạch**.
  - Nén lưu trữ: CSV `88.63 MB` $\to$ Refined Parquet `9.47 MB` (**`9.36x`**) $\to$ Hive Partitioned `year=/month=/` `10.07 MB` (**`8.80x`**, `25` thư mục tháng).
- **Minh họa (lấy từ Tab 1 Dashboard):** Biểu đồ cột dung lượng 3 tầng (`storage_comparison`) + bảng 6 bước Veracity.
- **Lời nói (~50s):** *"Qua 6 bước làm sạch từ 1,067,371 dòng thô còn lại 1,009,920 dòng sạch nhất quán. Nhờ lưu hướng cột Apache Parquet kết hợp Dictionary Encoding và nén Snappy, dung lượng giảm hơn 9 lần và phân vùng sẵn theo năm/tháng."*

---

## Slide 5: Phân Tích Lô Bằng Thuần Spark SQL & RFM `NTILE(4)`
- **Nội dung trên slide:**
  - Tổng hợp 25 tháng: `39,516` đơn hoàn tất, `£20,111,390.19` doanh thu (`85.70%` từ UK), cao điểm tháng `11/2011` (`£1.46M`).
  - Top sản phẩm: `22423 REGENCY CAKESTAND 3 TIER` (`£344,563.25`), `85123A WHITE HANGING HEART T-LIGHT HOLDER` (`5,464` hóa đơn).
  - Phân khúc `5,852` khách hàng bằng **Spark SQL `NTILE(4)`** minh bạch: nhóm `Champions` (`1,751` khách) đóng góp **`80.83%` doanh thu** (`£14.09M`, trung bình `15.00` đơn).
- **Minh họa (lấy từ Tab 2 Dashboard):** Biểu đồ doanh thu 25 tháng + Biểu đồ tròn `batch_rfm_segments`.
- **Lời nói (~50s):** *"Toàn bộ lớp xử lý lô dùng thuần Spark SQL. Đặc biệt thay vì dùng mô hình phân cụm hộp đen khó giải thích, em dùng hàm cửa sổ NTILE(4) trên 3 chiều Recency, Frequency, Monetary trong Spark SQL, cho thấy nhóm Champions chiếm khoảng 30% lượng khách nhưng tạo ra tới 80.83% tổng doanh thu."*

---

## Slide 6: Thiết Kế Đồ Thị Đồng Mua Hàng (`CoPurchaseGraphBuilder`)
- **Nội dung trên slide:**
  - Mô hình hóa: Đỉnh $V$ (`4,743` SKU), giỏ hợp lệ `2 <= |B| <= 80` (`34,651` giỏ) nhằm loại bỏ hóa đơn bán buôn ngoại lai gây clique $O(k^2)$.
  - Tối ưu **Half-Matrix Self-Join (`a.StockCode < b.StockCode`)**: giảm **50%** lượng dữ liệu shuffle trước khi chiếu 2 chiều.
  - Lọc `support >= 5`, `lift >= 1.2`, trọng số $w_{uv} = \text{count} \cdot \ln(1 + \text{lift})$, giữ `top-25` (`|E_full| = 73,696`) và `Backbone top-12` (`|E_backbone| = 38,375`).
- **Minh họa:** Sơ đồ luồng Half-Matrix Self-Join + 4 bước bất biến ($\forall (u,v)\in E: u,v \in V, u \neq v$).
- **Lời nói (~55s):** *"Đây là bước tốn I/O nhất của pipeline. Em lọc bỏ các giỏ vượt quá 80 món để tránh bùng nổ tổ hợp bậc hai và dùng điều kiện bất đối xứng a.StockCode < b.StockCode để giảm một nửa số cặp khi tự nối. Từ đó tạo đồ thị đầy đủ 73,696 cạnh và Backbone top-12 phục vụ tìm kiếm 2 bước."*

---

## Slide 7: Tự Cài Đặt `Weighted PageRank` (CSR & PySpark) & Đối Chứng Toán Học
- **Nội dung trên slide:**
  - Công thức $PR^{(t+1)}(v) = \frac{\alpha}{|V|} + (1-\alpha)\left(\sum_{(u,v)\in E} PR^{(t)}(u)\frac{w_{uv}}{W_{\text{out}}(u)} + \frac{1}{|V|}\sum_{u \in D} PR^{(t)}(u)\right)$ với $\alpha = 0.15$.
  - Hai cài đặt độc lập:
    1. **Mảng nén CSR (`indptr`, `indices`, `norm_weights`)** dùng `np.repeat` + `np.bincount` ($O(|V|+|E|)$).
    2. **PySpark DataFrame** cache `norm_edges` bằng `MEMORY_AND_DISK` + `localCheckpoint(eager=True)` mỗi 5 vòng cắt ngắn RDD lineage.
  - Kết quả kiểm chứng: Bảo toàn tổng xác suất **`1.0`** ở mọi vòng, $L_1$ giảm `0.6074 -> 0.00288`, sai số giữa Spark và CSR là **`2.904e-16`**.
- **Minh họa (lấy từ Tab 3 Dashboard):** Đồ thị hội tụ log-scale $L_1$ (`pagerank_convergence`).
- **Lời nói (~60s):** *"Vì PageRank mặc định của GraphFrames không dùng trọng số cạnh, em tự cài đặt Weighted PageRank trên cả mảng nén CSR lẫn PySpark DataFrame có xử lý phân phối lại đỉnh treo. Hai bản cài đặt cho kết quả trùng khớp tới sai số 2.9e-16 và giữ tổng xác suất đúng bằng 1.0 qua tất cả 15 vòng."*

---

## Slide 8: GraphFrames 0.8.3 — So Sánh Thứ Hạng, LPA & 2-Hop Motif Cross-Sell
- **Nội dung trên slide:**
  - **Weighted vs Unweighted PageRank:** Sản phẩm mua theo bộ có trọng số mạnh tăng hạng rõ rệt (`82483 WOOD 2 DRAWER CABINET`: `+31` bậc; `82494L WOODEN FRAME`: `+18` bậc).
  - **Label Propagation (`187` cụm):** Tự động đặt tên cụm theo từ khóa sản phẩm (`Heart & Metal`, `Box & Tin`, `Bag & Lunch`, `Christmas & Decoration`).
  - **2-Hop Motif `(a)-[e1]->(b); (b)-[e2]->(c); !(a)-[]->(c)` (`17,601` gợi ý):** Ví dụ `22423 REGENCY CAKESTAND` $\to$ `23174 SUGAR BOWL` $\to$ `23172 TEA PLATE PINK` (lift cầu nối `71.07`).
- **Minh họa (lấy từ Tab 3 Dashboard):** Hình Ego-Network SVG 2 vòng của sản phẩm `22423` + Bảng đối chiếu `rank_delta`.
- **Lời nói (~55s):** *"Khi xét trọng số đồng mua, các mặt hàng nội thất gỗ và phụ kiện ghép bộ tăng từ 18 đến 31 bậc so với PageRank không trọng số. Kết hợp Label Propagation chia 187 cụm và Motif 2 bước tìm ra các gợi ý bán chéo bắc cầu có ý nghĩa thực tế."*

---

## Slide 9: Demo Trực Tiếp Giao Diện Web Warm Editorial (FastAPI + React)
- **Nội dung trên slide:**
  - `src/dashboard/api.py` (FastAPI chỉ-đọc SQLite `?mode=ro`) + `src/dashboard/web/` (React/TypeScript/Tailwind, Recharts, Ego-Network SVG 2 vòng tương tác, `Ctrl+K` tìm SKU, font `@fontsource` offline).
  - Lộ trình demo 60 giây: Tab 1 (Veracity & Parquet) $\to$ Tab 2 (`NTILE(4)` RFM) $\to$ Tab 3 (chọn mã `22423` / `85099B` xem Ego-Network SVG, click đổi tâm, phóng to toàn màn hình & hội tụ $L_1$) $\to$ Tab 4 (3 Benchmark).
- **Minh họa:** Ảnh chụp màn hình Tab 3 Ego-Network SVG hoặc bật live app trên `http://127.0.0.1:8000`.
- **Lời nói (~45s):** *"Giao diện demo được xây dựng lại bằng FastAPI và React theo phong cách Warm Editorial tối giản, chữ serif rõ nét trên máy chiếu, kèm tìm nhanh SKU bằng Ctrl+K và đồ thị Ego-Network SVG 2 vòng cho phép click bất kỳ nút nào để xoay tâm sản phẩm tức thì."*

---

## Slide 10: Thực Nghiệm 1 & 2 — Lưu Trữ Parquet & Tinh Chỉnh Spark
- **Nội dung trên slide:**
  - **SQL Storage Benchmark (4 truy vấn trên 1.067M dòng):**
    - `Q1_Peak_Season_Filter`: `0.8602s` (CSV) $\to$ `0.0031s` (Partitioned Parquet) = **`277.09x`** nhanh hơn, giảm **`99.69%`** I/O.
    - `Q4_UK_Wholesale_Point`: `0.7932s` $\to$ `0.0028s` = **`281.20x`** nhanh hơn, giảm **`99.91%`** I/O (`0.078 MB` đọc thực tế).
  - **Spark Tuning (`992,069` dòng Completed):**
    - `4p Uncached`: `218.71s` (riêng Motif `99.33s` vì tính lại tự nối 3 lần).
    - `8p + MEMORY_AND_DISK`: **`52.19s`** (**nhanh hơn 4.19x**, Motif còn `5.08s`).
    - `32p Over-Partitioned`: `76.45s` (chậm hơn **1.46x** do chi phí lập lịch task nhỏ).
- **Minh họa (lấy từ Tab 4 Dashboard):** Hai biểu đồ cột SQL Storage (thời gian & MB đọc) + biểu đồ cột chồng Spark Tuning 5 pha.
- **Lời nói (~55s):** *"Thực nghiệm lưu trữ chứng minh phân vùng Hive kết hợp chiếu cột giảm trên 99.6% lượng dữ liệu đọc từ đĩa và tăng tốc từ 65 đến 281 lần so với CSV. Thực nghiệm tinh chỉnh Spark cho thấy cache MEMORY_AND_DISK với 8 partitions đạt hiệu năng tối ưu 52.19 giây, nhanh gấp 4.19 lần so với chạy không cache."*

---

## Slide 11: Thực Nghiệm 3 — Đường Cong Mở Rộng Quy Mô (`250K -> 1.07M -> 3.0M`)
- **Nội dung trên slide:**
  - So sánh **Single-Thread Python (Pandas + CSR)** vs **Distributed PySpark (8p + Cache)** qua 3 mốc dữ liệu tăng **12 lần**.
  - `250K`: Python `0.69s` (`1.00x`) vs PySpark `14.36s` (`1.00x`).
  - `1.07M`: Python `3.44s` (`5.02x`) vs PySpark `33.57s` (`2.34x`).
  - `3.0M`: Python `6.43s` (`9.37x`, RAM `2.12 GB`) vs PySpark `57.17s` (**`3.98x`**).
  - **Phân tích trung thực:** Khi dữ liệu vừa RAM 1 máy, Python không mất chi phí JVM/shuffle nên nhanh hơn về trị tuyệt đối; nhưng tốc độ phình thời gian của PySpark chậm hơn **2.35 lần** (`3.98x` vs `9.37x`) và không bị trần RAM đơn máy.
- **Minh họa (lấy từ Tab 4 Dashboard):** Biểu đồ đường `scaling_benchmark_results` (`250K -> 1.07M -> 3.0M`).
- **Lời nói (~50s):** *"Ở thực nghiệm mở rộng quy mô từ 250 nghìn lên 3 triệu dòng, em giữ quan điểm đánh giá trung thực: với dưới 3 triệu dòng vừa RAM 1 máy, Python CSR chạy nhanh hơn vì không có chi phí khởi tạo JVM và shuffle. Tuy nhiên độ dốc tăng thời gian của PySpark chỉ là 3.98 lần so với 9.37 lần của Python, khẳng định ưu thế khi mở rộng ra cụm nhiều máy."*

---

## Slide 12: Tổng Kết, Kiểm Thử & Sẵn Sàng Vấn Đáp
- **Nội dung trên slide:**
  - Hoàn thiện trọn vẹn `CLO1–CLO4` trên dữ liệu thật `1,067,371` dòng UCI Online Retail II.
  - Đảm bảo chất lượng kỹ nghệ: **`18/18` PyTest PASSED** (có test biên suy biến & kiểm chứng khớp số học Spark vs CSR $< 10^{-7}$), **`ruff` 0 lỗi**, codebase sạch gọn hoàn toàn trong 4 trụ cột công nghệ.
- **Lời nói (~30s):** *"Tóm lại, hệ thống đã hoàn thành đầy đủ pipeline thực tế, kiểm chứng toán học với sai số 2.9e-16, 18 bài test tự động đạt 100% và bộ thực nghiệm đa chiều. Em xin cảm ơn Thầy đã lắng nghe và rất mong nhận được câu hỏi phản biện từ Thầy ạ."*
