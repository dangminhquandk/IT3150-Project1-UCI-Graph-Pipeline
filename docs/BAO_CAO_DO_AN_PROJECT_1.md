# BÁO CÁO ĐỒ ÁN HỌC PHẦN PROJECT I (IT3150)

**TRƯỜNG ĐẠI HỌC BÁCH KHOA HÀ NỘI**  
**TRƯỜNG CÔNG NGHỆ THÔNG TIN VÀ TRUYỀN THÔNG (SoICT)**  
**BỘ MÔN KHOA HỌC MÁY TÍNH**

---

- **Học phần:** IT3150 — Project I (Học kỳ 2026.1)
- **Tên đề tài:** Xây dựng Data Pipeline phân tán phục vụ xử lý và phân tích dữ liệu mạng lưới quy mô lớn (sử dụng Apache Spark & GraphFrames) — *Ứng dụng trên mạng lưới đồng mua hàng Thương mại điện tử thực tế (UCI Online Retail II)*
- **Sinh viên thực hiện:** Đặng Minh Quân — **MSSV:** `202416323` — **Lớp:** Khoa học Máy tính IT1 01 - K69
- **Giảng viên hướng dẫn:** TS. Đỗ Tuấn Anh
- **Thời gian thực hiện:** Học kỳ 2026.1 (Tháng 09/2026 – Tháng 12/2026)

---

## TÓM TẮT ĐỒ ÁN & ÁNH XẠ CHUẨN ĐẦU RA (CLOs)

Đồ án xây dựng một đường ống xử lý dữ liệu và phân tích đồ thị phân tán hoàn chỉnh (*Distributed Lakehouse & Co-Purchase Graph Analytics Pipeline*) trên bộ dữ liệu giao dịch thương mại điện tử thực tế **UCI Online Retail II** (`1,067,371` dòng giao dịch tại Vương quốc Anh giai đoạn `12/2009 – 12/2011`). Hệ thống kết hợp tổ chức lưu trữ hướng cột 3 tầng (**Raw CSV $\rightarrow$ Refined Parquet/Snappy $\rightarrow$ Hive-Partitioned Parquet `year=/month=/`**), phân tích lô bằng thuần **PySpark SQL**, dựng đồ thị đồng mua hàng phân tán qua phép *Half-Matrix Self-Join*, tự cài đặt tường minh giải thuật **Weighted PageRank** trên cả mảng nén **CSR** (Python/NumPy) lẫn **PySpark DataFrame** (sai số đối chứng $L_1 = 2.904 \times 10^{-16}$), kết hợp **GraphFrames 0.8.3** (**Unweighted PageRank**, **Label Propagation**, **2-Hop Motif Finding**) và kiểm chứng định lượng qua **3 thực nghiệm hiệu năng** cùng giao diện web **Warm Editorial** 4 tab (**FastAPI + React/Tailwind**, Recharts & Ego-Network SVG tương tác, font offline) trên nền **SQLite 3** chỉ-đọc.

| Chuẩn đầu ra | Yêu cầu học phần IT3150 | Minh chứng triển khai trong đồ án |
| :--- | :--- | :--- |
| **CLO1** | Cài đặt cấu trúc dữ liệu & giải thuật cốt lõi | Đồ thị đồng mua hàng $G=(V,E)$ & $G_{\text{backbone}}$; cấu trúc mảng nén CSR (`indptr`, `indices`, `norm_weights`); tự cài đặt `Weighted PageRank` có phân phối lại đỉnh treo trên cả CSR & PySpark (`src/analytics/weighted_pagerank.py`), kết hợp LPA & 2-Hop Motif. |
| **CLO2** | Sử dụng ngôn ngữ & công cụ hiện đại xây dựng ứng dụng hoàn chỉnh | Python 3.10, PySpark 3.5.3, GraphFrames 0.8.3, PyArrow/Parquet (Snappy), SQLite 3 (`data/serving_layer.db`), FastAPI + React/Tailwind (`src/dashboard/api.py`, `src/dashboard/web/`), Docker Compose cụm Spark Standalone (1 Master + 2 Workers) và 18 bài test PyTest. |
| **CLO3** | Đánh giá hiệu năng & viết báo cáo kỹ thuật | 3 thực nghiệm đo bằng `time.perf_counter()` và `psutil`: (1) SQL Storage CSV vs Parquet (speedup tới **281.20x**, giảm I/O tới **99.91%**), (2) Tinh chỉnh Spark `4p Uncached` (`218.71s`) vs `8p Cached` (`52.19s`, nhanh hơn **4.19x**) vs `32p` (`76.45s`), (3) Đường cong mở rộng quy mô `250K -> 1.07M -> 3.0M` dòng. |
| **CLO4** | Khả năng tự học & làm chủ công nghệ mới | Thiết kế pipeline xử lý dữ liệu bẩn thực tế (đơn hủy `'C...'`, phí kế toán `POST`/`BANK CHARGES`, trùng dòng hóa đơn), làm chủ `MEMORY_AND_DISK` cache, `localCheckpoint` cắt ngắn RDD lineage và phân tích điểm cắt Single-node vs Distributed. |

---

## CHƯƠNG 1: ĐẶT VẤN ĐỀ & BÀI TOÁN PHÂN TÍCH MẠNG LƯỚI ĐỒNG MUA HÀNG

### 1.1. Bối cảnh thực tế của dữ liệu giao dịch bán lẻ quy mô lớn
Trong thương mại điện tử hiện đại, dữ liệu lịch sử hóa đơn mua hàng không chỉ phục vụ thống kê doanh thu theo thời gian mà còn chứa đựng cấu trúc liên kết ẩn giữa các sản phẩm thông qua hành vi **mua kèm trong cùng một giỏ hàng (Market-Basket Co-Purchase)**. Khi số lượng giao dịch tăng lên hàng triệu dòng, việc phân tích trực tiếp trên tệp văn bản thô (CSV) hoặc xử lý toàn bộ bằng cấu trúc từ điển đơn luồng trong RAM gặp ba rào cản kỹ thuật rõ rệt:
1. **Nút thắt I/O lưu trữ hướng dòng:** Đọc CSV buộc phải quét tuần tự toàn bộ hàng và phân tích chuỗi tất cả các cột kể cả khi truy vấn chỉ cần lọc theo một tháng và 2–3 cột.
2. **Chất lượng dữ liệu thực tế (Veracity):** Dữ liệu vận hành thực tế tại cửa hàng bán lẻ luôn lẫn các hóa đơn trả hàng/hủy đơn, mã phí kế toán/vận chuyển, đơn giá bằng 0 do điều chỉnh tồn kho, thiếu tên sản phẩm hoặc tách nhiều dòng trùng cùng một mã hàng trong một hóa đơn.
3. **Bùng nổ tổ hợp khi dựng đồ thị đồng mua hàng:** Nếu một hóa đơn bán buôn chứa $k$ mã hàng khác nhau, phép ghép cặp tất cả các cặp sản phẩm sinh ra $\binom{k}{2} = O(k^2)$ cạnh. Khi không kiểm soát kích thước giỏ hàng ngoại lai và không có ngưỡng lọc thống kê, đồ thị bị bão hòa bởi các *clique* nhiễu và phép tìm kiếm đường đi 2 bước bùng nổ.

### 1.2. Đặc tả bộ dữ liệu thực tế UCI Online Retail II
Đề tài sử dụng toàn bộ bộ dữ liệu học thuật **UCI Online Retail II** (từ UC Irvine Machine Learning Repository, `https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip`), ghi nhận giao dịch thực của một doanh nghiệp bán lẻ quà tặng trực tuyến có trụ sở tại Vương quốc Anh từ `01/12/2009` đến `09/12/2011` qua 2 sheet Excel (`Year 2009-2010`: `525,461` dòng; `Year 2010-2011`: `541,910` dòng):

- **Tổng số dòng thô:** `1,067,371` dòng giao dịch (`88.63 MB` CSV UTF-8).
- **Tổng số hóa đơn thô:** `53,628` mã `Invoice`.
- **Số mã sản phẩm danh mục hợp lệ sau chuẩn hóa:** `4,743` mã `StockCode` thực tế (bên cạnh các mã phí kế toán như `POST`, `D`, `M`, `BANK CHARGES`, `DOT`, `CRUK`, `ADJUST`, `TEST`...).
- **Thuộc tính gốc:** `Invoice`, `StockCode`, `Description`, `Quantity`, `InvoiceDate`, `Price`, `Customer ID`, `Country`.

### 1.3. Mục tiêu và Phạm vi công nghệ ("Vừa tầm & Giải thích được 100%")
Hệ thống được thiết kế theo triết lý kỹ nghệ tối giản (**KISS/YAGNI**), chỉ sử dụng **4 trụ cột công nghệ chuẩn mực**:
1. **Python 3.10 + Cấu trúc mảng nén CSR (`numpy`, `pandas`, `openpyxl`, baseline đơn luồng thuần Python/CSR).**
2. **Apache Spark 3.5.3 (`DataFrame` & `Spark SQL`) + Lưu trữ Apache Parquet 3 tầng (`pyarrow`, `Snappy`, phân vùng Hive `year=/month=/`).**
3. **GraphFrames 0.8.3 (`graphframes:0.8.3-spark3.5-s_2.12`) + Thuật toán tự cài đặt `Weighted PageRank`.**
4. **SQLite 3 chuẩn (`sqlite3` stdlib) + FastAPI chỉ-đọc & React/Tailwind (`src/dashboard/api.py`, `src/dashboard/web/`, phong cách Warm Editorial kèm font `@fontsource` offline).**

---

## CHƯƠNG 2: CƠ SỞ LÝ THUYẾT

### 2.1. Lưu trữ hướng cột Apache Parquet, nén Snappy & Phân vùng Hive
- **Lưu trữ hướng dòng (CSV) vs Hướng cột (Parquet):** Tệp CSV lưu tuần tự từng dòng nên muốn đọc cột `Line_Total` vẫn phải đọc toàn bộ các cột còn lại qua đĩa và phân tích dấu phẩy. Apache Parquet lưu từng cột liên tiếp nhau trong mỗi *Row Group*, giúp truy vấn chỉ đọc đúng các cột được yêu cầu (**Column Projection**).
- **Mã hóa từ điển & Thống kê Footer:** Các cột có nhiều giá trị lặp (như `Country`, `Order_Status`, `StockCode`) được ánh xạ sang mã nguyên nhỏ gọn (*Dictionary Encoding*) trước khi nén bằng thuật toán tốc độ cao **Snappy**. Mỗi *Row Group* lưu giá trị `min/max` trong phần Footer giúp bỏ qua các khối không thỏa mãn điều kiện lọc (**Predicate Pushdown**). *Lưu ý thực nghiệm:* ở tập UCI sạch `1,009,920` dòng hiện tại, tầng `Refined Parquet` được ghi thành `1` Row Group (`rows_per_group <= 1,048,576`) nên mức tăng tốc `21–48x` so với CSV đến chủ yếu từ **Column Projection + nén Snappy/Dictionary (được Sort-on-Write khuếch đại) + bộ giải mã vector PyArrow**; cơ chế **Row Group Min/Max Pruning** phát huy khi bảng lớn vượt nhiều Row Group, còn **Partition Pruning** phát huy rõ trên tầng Hive 25 tháng (`281.20x`).
- **Phân vùng Hive (`year=YYYY/month=MM/`):** Tách dữ liệu vật lý thành các thư mục con theo thời gian. Khi truy vấn lọc `year=2011 AND month=11`, bộ đọc chỉ mở đúng thư mục `year=2011/month=11/` và bỏ qua 24 phân vùng còn lại (**Partition Pruning**).

### 2.2. Mô hình xử lý phân tán PySpark DataFrame & Quản lý bộ nhớ
- **Biến đổi lười (Lazy Evaluation) & Shuffle:** Các phép biến đổi như `filter`, `select` (*narrow dependencies*) chạy song song trên từng partition mà không truyền dữ liệu qua mạng. Ngược lại, `groupBy` hay `join` (*wide dependencies*) gây ra bước **Shuffle** (gom dữ liệu cùng khóa về cùng partition). Số lượng partition shuffle (`spark.sql.shuffle.partitions`) cần cân bằng với số nhân CPU: quá ít gây thiếu song song và tràn bộ nhớ mỗi task, quá nhiều gây chi phí lập lịch task nhỏ.
- **Caching & Cắt ngắn Lineage trong thuật toán lặp:** Khi nhiều bước phân tích đọc lại cùng một đồ thị (PageRank, LPA, Motif), lưu trung gian bằng `persist(StorageLevel.MEMORY_AND_DISK)` tránh tính lại phép tự nối từ đầu. Với các thuật toán lặp (như `Weighted PageRank`), việc nối `pr_df` qua nhiều vòng khiến đồ thị kế hoạch (plan/lineage) phình to theo cấp số nhân nếu không cắt; gọi `localCheckpoint(eager=True)` định kỳ mỗi 5 vòng sẽ ngắt chuỗi phụ thuộc cũ và giữ kích thước cây thực thi ở mức hằng số.

### 2.3. Đồ thị có hướng có trọng số & Biểu diễn mảng nén CSR
Một đồ thị có hướng có trọng số được định nghĩa là $G = (V, E, w)$ với $V$ là tập đỉnh sản phẩm ($|V| = N$), $E \subseteq V \times V$ là tập cạnh có hướng không tự khuyên ($u \neq v$), và $w: E \to \mathbb{R}^+$ là hàm trọng số cạnh.

Khi cài đặt đơn luồng tối ưu bộ nhớ đệm (trên CPU đơn máy), thay vì dùng danh sách lồng nhau hoặc từ điển Python tốn nhiều con trỏ, đồ thị được nén thành **CSR (Compressed Sparse Row)** gồm 3 mảng liên tiếp:
- `indptr` (độ dài $N + 1$): các cạnh xuất phát từ đỉnh $u$ nằm ở chỉ số `[indptr[u], indptr[u+1])`.
- `indices` (độ dài $|E|$): chỉ số đỉnh đích $v$ của từng cạnh.
- `norm_weights` (độ dài $|E|$): trọng số đã chuẩn hóa $w_{uv} / W_{\text{out}}(u)$.

Nhờ lưu trữ liền kề trên bộ nhớ, mỗi vòng duyệt toàn bộ cạnh của CSR chỉ tốn thời gian $O(|V| + |E|)$ và không gian $O(|V| + |E|)$.

### 2.4. Giải thuật Weighted PageRank có phân phối lại đỉnh treo
Khác với PageRank không trọng số mặc định của GraphFrames (chia đều điểm cho mọi cạnh ra bất kể tần suất mua kèm là 5 hay 1,000 lần), **Weighted PageRank** truyền xác suất tỷ lệ thuận với độ mạnh liên kết $w_{uv}$:

$$PR^{(t+1)}(v) = \frac{\alpha}{|V|} + (1 - \alpha)\left(\sum_{(u, v) \in E} PR^{(t)}(u) \cdot \frac{w_{uv}}{W_{\text{out}}(u)} + \frac{1}{|V|}\sum_{u \in D} PR^{(t)}(u)\right)$$

Trong đó:
- $\alpha = 0.15$ là xác suất nhảy ngẫu nhiên (damping factor $1 - \alpha = 0.85$).
- $W_{\text{out}}(u) = \sum_{(u, k) \in E} w_{uk}$ là tổng trọng số cạnh đi ra khỏi $u$.
- $D = \{u \in V : W_{\text{out}}(u) = 0\}$ là tập các **đỉnh treo (dangling nodes)** — các sản phẩm không có cạnh ra nào. Khối lượng xác suất từ $D$ bắt buộc phải được phân phối đều về mọi đỉnh trong $V$ ở mỗi vòng để đảm bảo bất biến bảo toàn xác suất:

$$\sum_{v \in V} PR^{(t)}(v) = 1.0 \quad \forall t \ge 0$$

Vòng lặp dừng khi chuẩn $L_1$ giữa hai vòng liên tiếp thỏa mãn $\|PR^{(t+1)} - PR^{(t)}\|_1 < \text{tol}$ hoặc đạt `max_iter`.

### 2.5. Label Propagation (LPA) & 2-Hop Graph Motif
- **Label Propagation (`labelPropagation`):** Mỗi đỉnh khởi tạo nhãn bằng chính ID của mình. Ở mỗi vòng, đỉnh cập nhật nhãn theo nhãn xuất hiện nhiều nhất ở các đỉnh láng giềng để tự động gom cụm các hệ sinh thái sản phẩm hay mua cùng nhau với chi phí gần tuyến tính $O(k \cdot |E|)$.
- **2-Hop Motif Finding:** Sử dụng mẫu đồ thị `(a)-[e1]->(b); (b)-[e2]->(c); !(a)-[]->(c)` ($a \neq c$) nhằm phát hiện các sản phẩm $c$ có mối liên hệ bắc cầu mạnh qua sản phẩm trung gian $b$, dù $a$ và $c$ chưa từng đạt ngưỡng mua kèm trực tiếp trong giỏ hàng.

---

## CHƯƠNG 3: THIẾT KẾ KIẾN TRÚC & MÔ HÌNH HÓA GIẢI THUẬT

### 3.1. Kiến trúc hệ thống 5 tầng

```mermaid
flowchart LR
    U["1. UCI Online Retail II\n1,067,371 rows · 53,628 invoices\n4,743 valid SKUs"] --> L["2. 3-Tier Parquet Lakehouse\n6-Step Veracity Cleansing\nRaw CSV -> Snappy -> Hive year=/month=/"]
    L --> B["3A. Pure Spark SQL Batch\nMonthly Revenue · Top 20 · Country\nSQL NTILE(4) RFM"]
    L --> G["3B. Co-Purchase Graph Engine\nHalf-Matrix Self-Join + Weighted PR\nGraphFrames LPA & 2-Hop Motif"]
    B --> S["4. SQLite 3 Serving Layer\ndata/serving_layer.db (14 tables)"]
    G --> S
    S --> D["5. FastAPI + React/Tailwind Web\nWarm Editorial · Recharts & SVG Ego-Network"]
```

### 3.2. Quy trình làm sạch Veracity 6 bước trên UCI Online Retail II (`src/storage/lakehouse_manager.py`)
Khác với dữ liệu nhân tạo sạch sẵn, UCI Online Retail II chứa nhiều bất thường nghiệp vụ cần xử lý cẩn thận:
1. **Phân loại đơn hủy `'C...'` & lọc khuyết khóa/ngày:** Gắn nhãn `Order_Status = 'Cancelled'` cho `19,494` dòng có mã `Invoice` bắt đầu bằng `'C'`, giữ phân biệt với đơn `Completed`; loại bỏ dòng thiếu `Invoice`, `StockCode`, hoặc `InvoiceDate` không hợp lệ (`0` dòng lỗi).
2. **Loại mã phí kế toán & bưu phí:** Hàm `is_non_product_stock_code()` loại bỏ `5,881` dòng (`0.551%`) mang mã `POST`, `D`, `M`, `BANK CHARGES`, `PADS`, `DOT`, `CRUK`, `ADJUST`, `TEST` hoặc mã chỉ chứa chữ cái (vì mọi mã SKU bán lẻ thật của UCI đều chứa ít nhất 1 chữ số).
3. **Loại đơn giá bất thường:** Loại bỏ `6,167` dòng (`0.578%`) có `Price <= 0` hoặc `NULL` (các bản ghi điều chỉnh kho hoặc hàng hỏng không phát sinh doanh thu).
4. **Kiểm tra số lượng hợp lệ:** Giữ `Quantity < 0` cho các đơn `Cancelled` để phản ánh đúng giá trị trả hàng; loại các dòng `Quantity = 0` hoặc đơn `Completed` có `Quantity <= 0`.
5. **Điền khuyết & chuẩn hóa `Description`:** Ánh xạ `59,863` dòng (`5.608%`) bị thiếu hoặc lệch mô tả về tên chuẩn phổ biến nhất của mỗi `StockCode` trong `products_catalog.csv`.
6. **Gộp khử trùng lặp `(Invoice, StockCode)`:** Do nhiều hóa đơn tách cùng một sản phẩm thành nhiều dòng con trong một đơn, hệ thống gom nhóm theo `(Invoice, StockCode)` (`SUM(Quantity)`, `ROUND(SUM(Quantity * Price), 2) AS Line_Total`), gộp `45,403` dòng trùng (`4.254%`) và thu được **`1,009,920` dòng sạch** (`992,069` `Completed` + `17,851` `Cancelled`).

### 3.3. Tư duy thuật toán 4 bước cho Bài toán Đồ thị Đồng mua hàng (`src/pipeline/graph_builder.py`)
1. **Mô hình hóa toán học:**
   - Tập đỉnh $V$: Toàn bộ `4,743` sản phẩm trong danh mục.
   - Tập giỏ hàng hợp lệ: Chỉ xét hóa đơn `Completed` có số lượng mã hàng khác nhau thỏa mãn **`2 <= |B| <= 80`**. *Lý do kỹ thuật:* Giỏ 1 món không tạo cạnh; trong khi một số ít hóa đơn bán buôn chứa hàng trăm mã hàng khác nhau sẽ sinh ra $O(k^2)$ cặp ngẫu nhiên gây nhiễu mạng lưới và lệch phân vùng (*shuffle skew*). Chặn trên `80` giữ lại **34,651 giỏ hàng bán lẻ thực chất**.
   - Với mỗi cặp $(u, v)$ thỏa $\text{support}(u, v) \ge 5$ và $\text{lift}(u, v) \ge 1.2$, hệ thống tính:
     $$\text{confidence}(u \to v) = \frac{|B(u) \cap B(v)|}{|B(u)|}, \quad \text{lift}(u, v) = \frac{|B(u) \cap B(v)| \cdot N_B}{|B(u)| \cdot |B(v)|}$$
     $$\text{jaccard}(u, v) = \frac{|B(u) \cap B(v)|}{|B(u)| + |B(v)| - |B(u) \cap B(v)|}, \quad w_{uv} = \text{co\_purchase\_count} \cdot \ln(1 + \text{lift}(u, v))$$
   - Giữ lại tối đa `top-25` láng giềng có $w_{uv}$ cao nhất mỗi đỉnh cho `Full Graph` (`|E_full| = 73,696`) và `top-12` cho `Backbone Graph` (`|E_backbone| = 38,375`).
2. **Xác lập tiệm cận & Bottleneck:**
   - Điểm nghẽn lớn nhất là phép tự nối `baskets.join(baskets, on="Invoice")`, có chi phí $O(\sum_b |b|^2 / P)$.
   - Tối ưu bằng **Half-Matrix Self-Join** (`a.StockCode < b.StockCode`), giảm **50% lượng dữ liệu shuffle** và nhóm tổng trước khi chiếu thành đồ thị có hướng hai chiều.
   - Giới hạn bậc ra $K = 12$ trên `Backbone` chặn độ phức tạp truy vấn Motif 2 bước ở mức $O(|V| \cdot K^2)$.
3. **Bất biến & Độ phức tạp:**
   - **Bất biến đóng đỉnh:** $\forall (u, v) \in E \implies u \in V \land v \in V \land u \neq v$.
   - **Bất biến Weighted PageRank:** $|\sum_{v \in V} PR^{(t)}(v) - 1.0| < 10^{-11}$ (CSR) và $\|PR_{\text{Spark}} - PR_{\text{CSR}}\|_1 < 10^{-7}$.
4. **Kiểm thử biên suy biến:** Tập rỗng ($N=0$), giỏ hàng 1 món ($|E|=0$), giỏ ngoại lai ($|B| > 80$), đỉnh cô lập/đỉnh treo ($d^+(u)=0$), đơn hủy `'C...'`, và mã sản phẩm ngoài danh mục.

---

## CHƯƠNG 4: CHI TIẾT CÀI ĐẶT & KẾT QUẢ THỰC NGHIỆM ĐỊNH LƯỢNG

Toàn bộ các con số dưới đây được trích xuất trực tiếp từ kết quả chạy pipeline hoàn chỉnh trên máy local (OpenJDK 21.0.8, Python 3.10.21, PySpark 3.5.3, RAM 16 GB) lưu tại `data/serving_layer.db`.

### 4.1. Kết quả Lakehouse 3 tầng & Nén lưu trữ (`storage_comparison`)

| Tầng lưu trữ | Định dạng & Nén | Chiến lược phân vùng | Số dòng | Dung lượng | Tỷ lệ nén | Số tệp |
| :--- | :--- | :--- | ---: | ---: | ---: | ---: |
| `1. Raw CSV Layer` | CSV (UTF-8), None | 1 tệp phẳng duy nhất | 1,067,371 | 88.63 MB | 1.00x | 1 |
| `2. Refined Parquet Layer` | Parquet + SNAPPY | Sort-on-Write (`year, month, StockCode`) | 1,009,920 | **9.47 MB** | **9.36x** | 1 |
| `3. Partitioned Parquet Layer` | Parquet + SNAPPY | Hive (`year=/month=/`) | 1,009,920 | **10.07 MB** | **8.80x** | 25 |

### 4.2. Kết quả Phân tích Lô bằng thuần Spark SQL (`src/batch/batch_processor.py`)
- **Tổng quan 25 tháng (`2009-12` $\to$ `2011-12`):** `39,516` hóa đơn `Completed`, `7,406` hóa đơn `Cancelled`, `11,402,565` đơn vị hàng bán ra, đạt tổng doanh thu **`£20,111,390.19`** (giá trị đơn hủy `£726,588.95`). Tháng cao điểm nhất là `2011-11` đạt `£1,457,742.24` (`2,751` đơn hoàn tất, giá trị trung bình giỏ hàng `£529.90`).
- **Thị trường theo Quốc gia (`43` quốc gia):** `United Kingdom` chiếm **`85.70%`** (`£17,235,110.48`, `36,184` đơn hoàn tất, `5,334` khách hàng định danh), theo sau là `EIRE` (`£628,928.63`, `3.13%`), `Netherlands` (`£549,952.66`, `2.73%`), `Germany` (`£388,829.75`, `1.93%`) và `France` (`£316,948.80`, `1.58%`).
- **Top 5 sản phẩm doanh thu cao nhất:** `#1 22423 REGENCY CAKESTAND 3 TIER` (`£344,563.25`, `3,918` hóa đơn), `#2 85123A WHITE HANGING HEART T-LIGHT HOLDER` (`£267,102.06`, `5,464` hóa đơn), `#3 85099B JUMBO BAG RED RETROSPOT` (`£185,566.47`, `4,013` hóa đơn), `#4 23843 PAPER CRAFT , LITTLE BIRDIE` (`£168,469.60`, `1` đơn sỉ lớn), `#5 47566 PARTY BUNTING` (`£149,187.05`, `2,674` hóa đơn).
- **Phân khúc khách hàng RFM bằng Spark SQL `NTILE(4)` (`5,852` khách hàng định danh):**

| Phân khúc RFM | Số khách hàng | Recency TB (ngày) | Frequency TB (đơn) | Monetary TB (£) | Tổng doanh thu (£) | Tỷ trọng |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `1. Champions` | 1,751 | 37.64 | 15.00 | 8,048.59 | 14,093,087.45 | **80.83%** |
| `2. Loyal Customers` | 1,171 | 123.61 | 4.36 | 1,672.85 | 1,958,908.00 | 11.24% |
| `3. Potential / Recent` | 1,181 | 210.75 | 2.52 | 755.93 | 892,756.63 | 5.12% |
| `4. At-Risk / Hibernating` | 1,749 | 405.54 | 1.29 | 280.00 | 489,712.65 | 2.81% |

### 4.3. Kết quả Đồ thị Đồng mua hàng, Weighted PageRank & GraphFrames 0.8.3
- **Quy mô đồ thị:** `|V| = 4,743` sản phẩm, `|E_full| = 73,696` cạnh, `|E_backbone| = 38,375` cạnh (`46,887` cạnh phục vụ truy vấn Ego-Network).
- **Hội tụ & Khớp số học `Weighted PageRank` (15 vòng lặp):** Sai số $L_1$ giảm đều từ `0.607376` (vòng 1) xuống `0.002878` (vòng 15); tổng xác suất ở cả 15 vòng giữ chính xác **`1.0`**; độ lệch $L_1$ giữa bản cài **PySpark** và bản **CSR Python/NumPy** đạt **`2.904e-16`** (sai số dấu phẩy động máy, chứng minh tính đúng đắn tuyệt đối).
- **Tác động của trọng số lên thứ hạng sản phẩm (`Weighted` vs `Unweighted`):**
  - Dẫn đầu toàn mạng vẫn là `85123A WHITE HANGING HEART T-LIGHT HOLDER` (`weighted_pr = 0.014328`, hạng `1`), `85099B JUMBO BAG RED RETROSPOT` (`weighted_pr = 0.009894`, tăng từ hạng `3` lên hạng `2`), và `20725 LUNCH BAG RED RETROSPOT` (`weighted_pr = 0.009688`, hạng `3`).
  - Nhiều sản phẩm chuyên biệt mua theo bộ tăng hạng vượt bậc khi xét trọng số cạnh, tiêu biểu như `82483 WOOD 2 DRAWER CABINET WHITE FINISH` (tăng **`+31` bậc**: hạng `72` $\to$ `41`), `82486 WOOD S/3 CABINET ANT WHITE FINISH` (tăng **`+23` bậc**: `59` $\to$ `36`), và `82494L WOODEN FRAME ANTIQUE WHITE` (tăng **`+18` bậc**: `30` $\to$ `12`, đồng mua tới `925` lần với `82482`).
- **Cụm cộng đồng Label Propagation (`187` cụm kết nối):** Các cụm lớn nhất phản ánh rõ dòng hàng thực tế tại Anh: `Cụm #1: Heart & Metal` (`1,723` sản phẩm, `25,751` cạnh nội cụm, tâm `85123A`), `Cụm #2: Box & Tin` (`359` sản phẩm, tâm `22551 PLASTERS IN TIN SPACEBOY`), `Cụm #3: Bag & Lunch` (`234` sản phẩm, tâm `20725 LUNCH BAG RED RETROSPOT`), `Cụm #4: Christmas & Decoration` (`144` sản phẩm, tâm `22086`), `Cụm #6: Pantry & Tins` (`90` sản phẩm, tâm `22720`).
- **Gợi ý Cross-sell 2 bước (`17,601` gợi ý Motif):** Ví dụ khi khách mua `22423 REGENCY CAKESTAND 3 TIER`, thông qua cầu nối `23174 REGENCY SUGAR BOWL GREEN` (`133` đơn chung, lift `5.72`), hệ thống gợi ý `23172 REGENCY TEA PLATE PINK` (`101` đơn chung, lift `71.07`) chưa từng đứng cạnh nhau trực tiếp trong top cạnh của `22423`; tương tự `85099B JUMBO BAG RED RETROSPOT` $\to$ `20725 LUNCH BAG RED RETROSPOT` $\to$ `22382 LUNCH BAG SPACEBOY DESIGN` (`775` & `808` đơn, lift `3.36` & `6.35`).

### 4.4. Thực nghiệm Hiệu năng 3 Bài Benchmark (`src/benchmark/pipeline_benchmark.py`)

#### Thực nghiệm 1 — SQL Storage Benchmark (Raw CSV vs Unpartitioned Parquet vs Partitioned Parquet)

| Truy vấn | Raw CSV (s / MB) | Unpart. Parquet (s / MB) | Partitioned Parquet (s / MB) | Speedup (Part. vs CSV) | Giảm I/O |
| :--- | :---: | :---: | :---: | ---: | ---: |
| `Q1_Peak_Season_Filter` (`2011-11`, `>=100`) | 0.8602s / 88.625 MB | 0.0232s / 3.442 MB | **0.0031s / 0.273 MB** | **277.09x** | **99.69%** |
| `Q2_Country_Q4_Revenue` (`2011 Q4`) | 0.8071s / 88.625 MB | 0.0383s / 1.734 MB | **0.0124s / 0.286 MB** | **65.27x** | **99.68%** |
| `Q3_Dec_Top_Products_Join` (`2010-12`) | 0.8360s / 88.625 MB | 0.0198s / 1.840 MB | **0.0097s / 0.090 MB** | **86.23x** | **99.90%** |
| `Q4_UK_Wholesale_Point` (`2010-11`, `Qty>=24`) | 0.7932s / 88.625 MB | 0.0166s / 1.187 MB | **0.0028s / 0.078 MB** | **281.20x** | **99.91%** |

#### Thực nghiệm 2 — Tinh chỉnh Partition & Cache trên Spark (`992,069` dòng Completed, `|V|=4,743`, `|E|=73,696`)

| Cấu hình Spark | Build (s) | GF PageRank (s) | Weighted PR (s) | LPA (s) | Motif 2-hop (s) | Tổng thời gian (s) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `Uncached (4 Partitions)` | 42.4192 | 29.1036 | 46.5550 | 1.3002 | 99.3282 | 218.7061 |
| `Cached MEMORY_AND_DISK (8 Partitions)` | **35.9381** | **3.0797** | **5.4384** | 2.6544 | **5.0843** | **52.1949** |
| `Over-Partitioned (32 Partitions)` | 43.5065 | 10.4713 | 8.8690 | 8.0528 | 5.5460 | 76.4456 |

- **Phân tích:** Bật `persist(MEMORY_AND_DISK)` tại `8` partitions giảm tổng thời gian từ `218.71s` xuống **`52.19s` (nhanh hơn 4.19x)**; riêng truy vấn `Motif 2-hop` tăng tốc **19.54x** (`99.33s` $\to$ `5.08s`) và `Weighted PageRank` tăng tốc **8.56x** (`46.56s` $\to$ `5.44s`) vì không phải tính lại phép tự nối giỏ hàng qua mỗi vòng lặp. Khi chia quá nhỏ lên `32` partitions cho đồ thị chỉ `4,743` đỉnh, tổng thời gian chậm đi **1.46x** (`76.45s`) do chi phí lập lịch task và gom shuffle dư thừa. *Ghi chú trung thực:* riêng pha `LPA` ở `4p Uncached` (`1.30s`) nhanh hơn `8p` (`2.65s`) và `32p` (`8.05s`) vì đồ thị chỉ ~4.7K đỉnh khiến mỗi superstep LPA rất nhạy với chi phí lập lịch/shuffle tăng theo số partition.

#### Thực nghiệm 3 — Đường cong mở rộng quy mô (`250K -> 1.07M -> 3.0M` dòng giao dịch)

| Mốc quy mô (tăng 12x) | Engine | Dòng sạch | Số giỏ | Build (s) | PageRank (s) | Tổng (s) | Peak RAM (MB) | Hệ số tăng vs 250K |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `250K` | Python (Pandas + CSR) | 233,866 | 8,036 | 0.6435 | 0.0232 | **0.6864** | 697.14 | 1.00x |
| `250K` | PySpark (8p + Cache) | 233,866 | 8,036 | 9.6863 | 4.6719 | 14.3582 | 75.77* | 1.00x |
| `1.07M (UCI Raw)` | Python (Pandas + CSR) | 992,069 | 34,651 | 3.3114 | 0.0565 | **3.4445** | 1,319.25 | 5.02x |
| `1.07M (UCI Raw)` | PySpark (8p + Cache) | 992,069 | 34,651 | 28.7946 | 4.7747 | 33.5693 | 74.50* | 2.34x |
| `3.0M` | Python (Pandas + CSR) | 2,789,183 | 97,250 | 6.2038 | 0.0546 | **6.4315** | 2,119.31 | **9.37x** |
| `3.0M` | PySpark (8p + Cache) | 2,789,183 | 97,250 | 51.9824 | 5.1879 | 57.1703 | 79.00* | **3.98x** |

*\*Ghi chú đo đạc trung thực: `psutil` đo RSS của tiến trình Python Driver (`~75–79 MB` ở PySpark vì dữ liệu nằm trên tiến trình JVM Executor riêng biệt, còn toàn bộ bảng Pandas/CSR nằm trực tiếp trong RSS Python Driver từ `697 MB` tăng lên `2,119 MB`).*

- **Nhận xét kỹ thuật trung thực về điểm cắt hiệu năng:** Ở quy mô 250K–3M dòng (vẫn lọt vừa vào 16 GB RAM của 1 máy), Python đơn luồng chạy nhanh hơn về thời gian tuyệt đối (`0.69s–6.43s` so với `14.36s–57.17s`) vì không tốn chi phí cố định khởi tạo kế hoạch Spark và shuffle qua socket JVM. Tuy nhiên, khi dữ liệu tăng **12 lần** (`250K -> 3.0M`), thời gian của Python tăng **`9.37x`** và RAM tiến trình Python tăng vọt lên `2.12 GB`, trong khi thời gian của PySpark chỉ tăng **`3.98x`** (tốc độ tăng chậm hơn **2.35 lần**, riêng giai đoạn lặp Weighted PageRank hầu như đi ngang ở `4.67s -> 5.19s` vì $|V| = 4,743$ cố định). Do đó, điểm mạnh của PySpark nằm ở **độ dốc mở rộng dưới tuyến tính và khả năng phân tán ra nhiều node Worker** khi tập giao dịch vượt quá giới hạn RAM đơn máy (hàng chục–hàng trăm triệu dòng). *Lưu ý phương pháp đo:* ở Thực nghiệm 1, Raw CSV chưa được tiền xử lý (phải parse chuỗi `InvoiceDate`) còn Parquet đã tách sẵn cột `year`/`month` nên speedup phản ánh hiệu quả tổng hợp của cả kiến trúc Lakehouse; ở Thực nghiệm 3, việc nhân bản dữ liệu giữ cố định danh mục `|V| = 4,743` nên chưa phản ánh tăng trưởng khi số lượng đỉnh tăng cùng cấp số.

---

## CHƯƠNG 5: KẾT LUẬN & HƯỚNG PHÁT TRIỂN

### 5.1. Kết luận
Đồ án đã hoàn thành toàn diện 4 chuẩn đầu ra (`CLO1–CLO4`) của học phần IT3150 trên bộ dữ liệu thực tế `1,067,371` dòng **UCI Online Retail II**:
- Làm sạch chặt chẽ 6 bước Veracity thu được `1,009,920` dòng giao dịch sạch và nén giảm **9.36x** dung lượng đĩa qua Apache Parquet + Snappy.
- Xây dựng thành công pipeline phân tích lô thuần Spark SQL (doanh thu `£20.11M`, 4 nhóm RFM `NTILE(4)`) và đồ thị đồng mua hàng `4,743` đỉnh / `73,696` cạnh.
- Tự cài đặt tường minh `Weighted PageRank` trên cả CSR Python/NumPy và PySpark DataFrame với sai số đối chứng $L_1 = 2.904 \times 10^{-16}$, kết hợp GraphFrames LPA (`187` cụm) và 2-Hop Motif (`17,601` gợi ý).
- Kiểm chứng đầy đủ 18 bài test tự động (`pytest`), `ruff` sạch lỗi, và 3 thực nghiệm benchmark trung thực.

### 5.2. Hạn chế & Hướng phát triển
- **Hạn chế:** Tập UCI Online Retail II chỉ gồm 4,743 sản phẩm bán lẻ nên sau bước gom giỏ hàng, đồ thị chiếu có kích thước vừa phải; việc chạy benchmark Docker nhiều node thực tế trên máy đơn vẫn chia sẻ tài nguyên CPU vật lý.
- **Hướng phát triển:** Mở rộng thử nghiệm trên bộ dữ liệu đa ngành lớn hơn (như Amazon Co-Purchasing `>500K` đỉnh) trên cụm nhiều máy chủ vật lý để đo trực tiếp điểm cắt vượt qua single-node RAM, đồng thời bổ sung trọng số suy giảm theo thời gian (*time-decay edge weights*) cho gợi ý sản phẩm theo mùa vụ.

---

## TÀI LIỆU THAM KHẢO
1. Chen, D., Sain, S. L., & Guo, K. (2012). *Data mining for the online retail industry: A case study of RFM model-based customer segmentation using data mining*. Journal of Database Marketing & Customer Strategy Management, 19(3), 197–208. (UCI Online Retail II Dataset).
2. Zaharia, M., et al. (2016). *Apache Spark: A Unified Engine for Big Data Processing*. Communications of the ACM, 59(11), 56–65.
3. Dave, A., Jindal, A., Li, L. E., Xin, R., Gonzalez, J., & Zaharia, M. (2016). *GraphFrames: An Integrated API for Mixing Graph and Relational Queries*. GRADES Workshop at ACM SIGMOD.
4. Page, L., Brin, S., Motwani, R., & Winograd, T. (1999). *The PageRank Citation Ranking: Bringing Order to the Web*. Stanford InfoLab Technical Report.
5. Raghavan, U. N., Albert, R., & Kumara, S. (2007). *Near linear time algorithm to detect community structures in large-scale networks*. Physical Review E, 76(3), 036106.
