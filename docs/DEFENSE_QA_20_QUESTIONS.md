# NGÂN HÀNG 20 CÂU HỎI VẤN ĐÁP 1-1 & ĐÁP ÁN CHI TIẾT (BỘ MÔN KHMT — SOICT)

Tài liệu ôn tập bảo vệ 1-1 với **TS. Đỗ Tuấn Anh** (`IT3150 - Project I`).  
Mỗi câu trả lời đều đi thẳng vào bản chất (**BLUF**), gắn số liệu thực chạy trong `data/serving_layer.db` và trỏ chính xác `file:symbol:line` để mở code đối chứng ngay tại buổi bảo vệ.

---

## NHÓM A: DỮ LIỆU THỰC TẾ UCI, LÀM SẠCH VERACITY & LƯU TRỮ PARQUET

### Câu 1: Vì sao bạn chọn bộ UCI Online Retail II và dữ liệu thô này có những lỗi thực tế gì mà bộ sinh giả lập không có?
- **BLUF:** UCI Online Retail II là tập hóa đơn bán lẻ thật tại Anh (`1,067,371` dòng, `53,628` hóa đơn, `4,743` SKU hợp lệ trong `12/2009–12/2011`), chứa đầy đủ "rác" vận hành thực tế: đơn hủy `'C...'`, mã phí kế toán, đơn giá $\le 0$, thiếu/lệch mô tả và nhiều dòng trùng cùng `(Invoice, StockCode)` trong một hóa đơn.
- **Dẫn chứng code & số liệu:**
  - Đọc 2 sheet Excel `Year 2009-2010` (`525,461` dòng) và `Year 2010-2011` (`541,910` dòng): `src/ingestion/uci_loader.py:parse_uci_excel_to_dataframe:169`.
  - Quy trình làm sạch 6 bước trong `src/storage/lakehouse_manager.py:cleanse_uci_transactions:59` ghi nhận số thật vào `data_quality_report`: `19,494` dòng hủy `'C...'`, `5,881` mã phí không phải sản phẩm, `6,167` dòng `Price <= 0`, `59,863` dòng chuẩn hóa `Description`, và gộp `45,403` dòng trùng `(Invoice, StockCode)` $\to$ còn `1,009,920` dòng sạch.

### Câu 2: Hàm `is_non_product_stock_code()` lọc mã phi sản phẩm theo quy tắc nào? Có rủi ro lọc nhầm SKU thật không?
- **BLUF:** Hàm loại các mã nằm trong tập hằng `NON_PRODUCT_CODES` (`POST`, `D`, `M`, `BANK CHARGES`, `PADS`, `DOT`, `CRUK`, `ADJUST`, `TEST`...), tiền tố `TEST`/`ADJUST`, và **mọi mã không chứa bất kỳ chữ số ASCII nào**.
- **Giải thích kỹ thuật:** Trong chuẩn đánh số SKU của UCI Online Retail II, toàn bộ hàng hóa vật lý đều có mã số 5 chữ số (hoặc 5 chữ số + 1 chữ cái phân biến thể màu như `85123A`, `85099B`), còn các mã hoàn toàn là chữ cái (`POST`, `M`, `S`, `B`, `CARRIAGE`, `MANUAL`) đều là bút toán kế toán/vận chuyển. Nhờ kiểm tra `any(ch.isdigit() for ch in cleaned)` ở `src/ingestion/uci_loader.py:is_non_product_stock_code:65`, toàn bộ `5,881` dòng phí bị loại sạch mà không làm rơi sản phẩm thật (đã kiểm thử trong `tests/test_uci_veracity_and_lakehouse.py`).

### Câu 3: Tại sao bạn gộp dòng trùng `(Invoice, StockCode)` bằng `SUM(Quantity)` thay vì `drop_duplicates(keep="first")`?
- **BLUF:** Trong hóa đơn bán lẻ thật, nhân viên thu ngân hoặc hệ thống POS có thể quét cùng một mã hàng nhiều lần ở các dòng riêng (ví dụ `4` cái ở dòng 1 và `2` cái ở dòng 2 của hóa đơn `536365`). Nếu dùng `drop_duplicates(keep="first")`, ta sẽ làm mất `2` sản phẩm và sai lệch doanh thu thật của hóa đơn.
- **Dẫn chứng code:** `src/storage/lakehouse_manager.py:cleanse_uci_transactions:139-158` tính `_line_amount = Quantity * Price` cho từng dòng rồi `groupby(["Invoice", "StockCode"]).agg(Quantity=("Quantity", "sum"), Line_Total=("_line_amount", "sum"))`. Nếu trong cùng một hóa đơn có dòng cộng và dòng trừ triệt tiêu về `0`, bộ lọc hậu kiểm loại bỏ ngay để bảo đảm tính nhất quán.

### Câu 4: Tại sao tầng `Partitioned Parquet` (`10.07 MB`) lại lớn hơn `Refined Parquet` (`9.47 MB`) một chút nhưng vẫn thắng áp đảo khi truy vấn?
- **BLUF:** Vì tách thành `25` tệp Parquet theo `year=/month=/` nên phải lặp lại phần *Parquet header/footer metadata* 25 lần và mỗi khối từ điển nhỏ hơn, làm tổng dung lượng tăng nhẹ `0.60 MB` (`8.80x` vs `9.36x` so với `88.63 MB` CSV). Đổi lại, khi truy vấn lọc theo thời gian, Spark/PyArrow chỉ đọc đúng 1 phân vùng thay vì quét cả bảng.
- **Số liệu thực nghiệm:** Ở truy vấn `Q4_UK_Wholesale_Point` (`year=2010, month=11`), `Partitioned Parquet` chỉ đọc **`0.078 MB`** (`74,446` dòng) trong **`0.0028s`**, nhanh gấp **`281.20x`** so với CSV (`0.7932s`, `88.625 MB`) và nhanh gấp **`5.9x`** so với Unpartitioned Parquet (`0.0166s`, `1.187 MB`) — xem `src/benchmark/pipeline_benchmark.py:_exec_parquet_query:225`.

### Câu 5: Cơ chế *Sort-on-Write* trong `LakehouseManager` giúp ích gì cho Parquet mà không tốn thêm dung lượng?
- **BLUF:** Trước khi ghi Parquet, bảng được sắp xếp theo `["year", "month", "StockCode", "Invoice"]` (`src/storage/lakehouse_manager.py:169`). Việc sắp xếp gom các giá trị giống nhau lại gần nhau giúp hai việc: tăng hiệu quả nén từ điển/RLE của Snappy và thu hẹp khoảng `[min, max]` trong Footer của từng *Row Group* để bộ đọc bỏ qua khối không khớp điều kiện lọc.

---

## NHÓM B: XÂY DỰNG ĐỒ THỊ, LỌC GIỎ HÀNG & PHÉP TỰ NỐI PHÂN TÁN

### Câu 6: Vì sao bạn phải lọc kích thước giỏ hàng `2 <= |B| <= 80` trước khi tự nối dựng đồ thị?
- **BLUF:** Giỏ hàng 1 sản phẩm (`|B| = 1`) không tạo ra bất kỳ cặp đồng mua nào nên loại sớm để giảm dữ liệu shuffle. Ngược lại, trong UCI có các đơn hàng bán buôn chứa hàng trăm mã hàng khác nhau (`|B| > 80`): một đơn 300 món sẽ tạo $\binom{300}{2} = 44,850$ cặp cạnh giả, vừa gây lệch tải partition (*shuffle skew*) vừa nối chằng chịt mọi sản phẩm không liên quan.
- **Dẫn chứng code & số liệu:** Bộ lọc `min_basket_size=2, max_basket_size=80` nằm tại `src/pipeline/graph_builder.py:build_from_dataframes:136-143`, lọc ra đúng **`34,651` giỏ hàng bán lẻ hợp lệ**, kiểm thử biên trực tiếp ở `test_wholesale_basket_filter_and_vertex_closure` (`tests/test_graph_and_weighted_pagerank.py`).

### Câu 7: Phép *Half-Matrix Self-Join* (`a.StockCode < b.StockCode`) tối ưu điều gì và giữ bất biến nào?
- **BLUF:** Khi nối bảng `baskets` với chính nó theo `Invoice`, điều kiện `a.StockCode < b.StockCode` loại bỏ toàn bộ cặp tự khuyên (`u == v`) và chỉ giữ đúng một nửa ma trận tam giác trên `(u, v)`, cắt **50% lượng bản ghi trung gian và shuffle** trước khi nhóm đếm `co_purchase_count` rồi mới nhân đôi đối xứng thành cạnh có hướng `u -> v` và `v -> u`.
- **Dẫn chứng code:** `src/pipeline/graph_builder.py:179-203` (`undirected_pairs` $\to$ `directed_raw`). Sau đó inner-join danh mục `vertices_base` đảm bảo **Bất biến đóng đỉnh**: $\forall (u, v) \in E: u \in V \land v \in V \land u \neq v$.

### Câu 8: Tại sao bạn dùng trọng số `edge_weight = co_purchase_count * ln(1 + lift)` thay vì dùng trực tiếp `co_purchase_count`?
- **BLUF:** Nếu chỉ dùng `co_purchase_count`, các sản phẩm bán chạy đại trà (như túi đựng quà phổ thông) sẽ luôn có số lần xuất hiện chung cao chỉ vì chúng xuất hiện ở mọi giỏ hàng, chứ không hẳn vì hai món có liên kết phụ thuộc thật sự. Nhân thêm $\ln(1 + \text{lift})$ vừa ưu tiên tần suất đồng mua cao vừa thưởng cho các cặp có xác suất mua kèm cao vượt kỳ vọng ngẫu nhiên ($\text{lift} \ge 1.2$), đồng thời dùng hàm log để tránh giá trị `lift` quá cực đoan của cặp hiếm chi phối hoàn toàn.
- **Dẫn chứng code:** `src/pipeline/graph_builder.py:224-230`.

### Câu 9: Ý nghĩa toán học của việc tách `Full Graph (top-25)` và `Backbone Graph (top-12)` là gì?
- **BLUF:** Nếu một đỉnh đầu mối có bậc ra $d^+(u) = 500$, bài toán tìm đường đi 2 bước `A -> B -> C` có độ phức tạp lên tới $O(|V| \cdot d_{\max}^2)$, dễ bùng nổ hàng triệu cặp nhiễu. Giữ tối đa `K=25` cạnh mạnh nhất cho `Full Graph` (`73,696` cạnh) phục vụ PageRank/LPA toàn cục và tỉa chặt còn `K=12` cho `Backbone Graph` (`38,375` cạnh) giúp chặn cứng chi phí tìm Motif 2 bước ở mức $O(|V| \cdot 12^2)$, khiến pha Motif khi cache chỉ mất **`5.08s`**.
- **Dẫn chứng code:** `src/pipeline/graph_builder.py:233-242`.

### Câu 10: Trong `CoPurchaseGraphBuilder`, tại sao `basket_item_orders` được đếm trên bảng `baskets` đã lọc `[2, 80]` thay vì dùng `total_orders` của toàn bộ hóa đơn?
- **BLUF:** Nếu mẫu số $|B(u)|$ dùng tổng đơn hàng (bao gồm cả đơn 1 món và đơn $>80$ món) trong khi tử số $|B(u) \cap B(v)|$ chỉ đếm trong tập giỏ `[2, 80]`, giá trị $\text{confidence}(u \to v)$ và $\text{jaccard}(u, v)$ sẽ bị lệch khỏi không gian xác suất chuẩn (thậm chí không nhất quán với `total_baskets`). Tính `basket_item_orders` trên chính tập `baskets` đảm bảo mọi chỉ số xác suất $0 < \text{confidence} \le 1$ và $0 < \text{jaccard} \le 1$ nhất quán tuyệt đối (`src/pipeline/graph_builder.py:173-176`).

---

## NHÓM C: GIẢI THUẬT WEIGHTED PAGERANK (CSR & SPARK) VÀ GRAPHFRAMES 0.8.3

### Câu 11: PageRank mặc định của GraphFrames khác gì với `Weighted PageRank` bạn tự cài đặt?
- **BLUF:** `g.pageRank()` của GraphFrames chỉ dùng cấu trúc liên kết nhị phân (chia đều xác suất $1/d^+(u)$ cho mọi cạnh đi ra từ $u$), bỏ qua cường độ đồng mua hàng. `Weighted PageRank` của em chia xác suất theo tỷ trọng $w_{uv} / W_{\text{out}}(u)$, giúp các cặp sản phẩm gắn kết chặt (như bộ tủ/khung gỗ trắng, bộ trà Regency) truyền nhiều uy tín hơn cho nhau.
- **Kết quả thực chứng:** `82483 WOOD 2 DRAWER CABINET WHITE FINISH` nhảy **`+31` bậc** (hạng `72` ở Unweighted $\to$ `41` ở Weighted), `82494L WOODEN FRAME ANTIQUE WHITE` nhảy **`+18` bậc** (`30` $\to$ `12`, có cạnh đồng mua `925` lần với `82482`).

### Câu 12: Xử lý đỉnh treo (*dangling nodes*) trong `Weighted PageRank` hoạt động ra sao để tổng xác suất luôn bằng `1.0`?
- **BLUF:** Một đỉnh $u \in D$ không có cạnh đi ra nào ($W_{\text{out}}(u) = 0$) sẽ làm "rò rỉ" toàn bộ xác suất $PR^{(t)}(u)$ khỏi mạng lưới qua mỗi vòng nếu không được thu hồi. Ở mỗi vòng lặp, thuật toán tính tổng khối lượng treo $M_D = \sum_{u \in D} PR^{(t)}(u)$ và chia đều $(1 - \alpha) \cdot \frac{M_D}{|V|}$ cộng vào mọi đỉnh trong $V$.
- **Dẫn chứng code:** `src/analytics/weighted_pagerank.py:run_weighted_pagerank_csr:144-155` (dùng `csr.dangling_mask`) và `src/analytics/weighted_pagerank.py:run_weighted_pagerank_spark:247-253` (dùng bảng `dangling_ids` tạo từ `left_anti` join). Mọi vòng đều kiểm tra bất biến `abs(total_mass - 1.0) < 1e-11` (CSR) / `< 1e-9` (Spark).

### Câu 13: Mảng nén CSR trong `weighted_pagerank.py` lưu trữ và nhân ma trận chuyển xác suất không dùng NetworkX như thế nào?
- **BLUF:** Đồ thị có trọng số chuẩn hóa được lưu trong `CSRWeightedGraph` (`src/analytics/weighted_pagerank.py:39`) bằng 3 mảng 1 chiều liên tục: `indptr`, `indices`, `norm_weights` cùng vector `out_counts`. Ở mỗi vòng lặp, `np.repeat(pr, csr.out_counts) * csr.norm_weights` tính toàn bộ luồng xác suất trên tất cả $|E|$ cạnh trong 1 phép nhân vector, rồi `np.bincount(csr.indices, weights=edge_flow, minlength=n)` cộng dồn về đỉnh đích trong $O(|V| + |E|)$ (~`0.00015s`/vòng trên `4,743` đỉnh).

### Câu 14: Tại sao `run_weighted_pagerank_spark` lại cần `localCheckpoint(eager=True)` mỗi 5 vòng lặp? Chuyện gì xảy ra nếu bỏ dòng này?
- **BLUF:** Trong thuật toán lặp trên PySpark DataFrame, mỗi vòng `pr_df` mới được tạo bằng cách tự nối `pr_df` cũ với chính nó qua `incoming_df`, khiến cây kế hoạch thực thi phình to theo cấp số nhân $O(2^t)$. Nếu không cắt ngắn bằng `localCheckpoint(eager=True)`, chỉ sau ~10–15 vòng, cây biểu thức Catalyst sẽ làm tràn vùng nhớ JVM Heap (`OutOfMemoryError` trong `TreeNode.generateTreeString`) — chính em đã gặp lỗi này trong quá trình kiểm thử và khắc phục triệt để bằng checkpoint ban đầu cho `norm_edges`/`pr_df` cùng `localCheckpoint` chu kỳ 5 vòng (`src/analytics/weighted_pagerank.py:217-285`).

### Câu 15: Làm sao bạn chắc chắn bản tự cài phân tán PySpark và bản CSR đơn luồng cho kết quả toán học giống hệt nhau?
- **BLUF:** Em thiết lập kiểm thử khớp số học tự động (*Numerical Parity*) cả trong bộ PyTest (`test_weighted_pagerank_spark_vs_csr_numerical_parity`) lẫn ngay trong pipeline chính (`src/analytics/graph_analytics.py:134-156`), kiểm tra điều kiện $\|PR_{\text{Spark}} - PR_{\text{CSR}}\|_1 < 10^{-7}$. Trên toàn bộ đồ thị UCI (`4,743` đỉnh, `73,696` cạnh), sai số đo thực tế sau 15 vòng chỉ là **`2.904e-16`** (sai số dấu phẩy động IEEE-754).

### Câu 16: Thuật toán Label Propagation (LPA) đặt tên cụm sản phẩm như thế nào và kết quả trên tập UCI có ý nghĩa gì?
- **BLUF:** GraphFrames `labelPropagation(maxIter=10)` chỉ trả về mã số nguyên `community_id` dài (`42949673091`...), không có tên ngữ nghĩa. Em tách các đỉnh cô lập bậc 0 về nhóm `-1`, rồi trong hàm `_extract_top_keywords()` (`src/analytics/graph_analytics.py:70`), em tổng hợp các từ khóa sản phẩm của cụm (loại stop-word/màu sắc chung) theo trọng số `weighted_pagerank` để tự động đặt tên cụm thực tế: `Cụm #1: Heart & Metal` (`1,723` SKU), `Cụm #2: Box & Tin` (`359` SKU), `Cụm #3: Bag & Lunch` (`234` SKU)...

### Câu 17: Biểu thức Motif `(a)-[e1]->(b); (b)-[e2]->(c); !(a)-[]->(c)` hoạt động ra sao và tại sao cần thêm bước lọc `left_anti` với `full_edges_df`?
- **BLUF:** Mẫu Motif tìm các bộ ba sản phẩm sao cho $a$ thường mua cùng $b$, $b$ thường mua cùng $c$, nhưng trên `Backbone` chưa có cạnh trực tiếp $a \to c$. Tuy nhiên, do `Backbone` chỉ giữ `top-12` cạnh nên có thể $a \to c$ vẫn tồn tại ở vị trí `13..25` trong `Full Graph`; vì vậy em nối `left_anti` thêm một lần với `full_edges_df` (`src/analytics/graph_analytics.py:_extract_motif_recommendations:413-421`) để đảm bảo $c$ thực sự là sản phẩm gợi ý mới chưa có liên kết trực tiếp với $a$, thu được `17,601` gợi ý chất lượng cao.

---

## NHÓM D: PHÂN TÍCH BENCHMARK, ĐIỂM CẮT SCALING & ĐÁNH ĐỔI THIẾT KẾ

### Câu 18: Giải thích kết quả Spark Tuning Benchmark: tại sao `8 Partitions + Cache` nhanh gấp `4.19x` so với `4p Uncached`, còn `32 Partitions` lại chậm đi?
- **BLUF:** Khi không bật cache (`4p Uncached`, `218.71s`), mỗi vòng lặp PageRank, LPA và đặc biệt là 3 nhánh của Motif (`99.33s`) phải tính lại phép tự nối giỏ hàng từ Parquet nhiều lần. Bật `persist(MEMORY_AND_DISK)` tại `8` partitions (khớp số nhân CPU thực tế) giúp đồ thị được tái sử dụng ngay trong bộ nhớ, kéo tổng thời gian xuống **`52.19s`** (Motif giảm **19.54x** xuống `5.08s`). Ngược lại, chia `32` partitions cho bảng cạnh chỉ `73,696` dòng (~vài MB) khiến chi phí lập lịch task và gom shuffle lớn hơn lợi ích song song, làm chậm lại thành **`76.45s`**. (`src/benchmark/pipeline_benchmark.py:run_spark_tuning_benchmark:300`).

### Câu 19: Trong thực nghiệm Scaling `250K -> 1.07M -> 3.0M`, tại sao Python đơn luồng vẫn chạy nhanh hơn PySpark (`6.43s` vs `57.17s`)? Vậy dùng PySpark để làm gì?
- **BLUF:** Em giữ số liệu đo thật trung thực: ở quy mô tới `3.0M` dòng (chứa vừa trong 16 GB RAM 1 máy), Python + CSR không chịu chi phí cố định khởi tạo kế hoạch Spark, tuần tự hóa qua JVM và shuffle nên thời gian tuyệt đối nhanh hơn. Tuy nhiên, nhìn vào **độ dốc tăng trưởng (`growth_vs_250k`)** khi dữ liệu tăng **12 lần**: thời gian Python tăng **`9.37x`** (RAM tăng vọt từ `697 MB` lên `2,119 MB`), còn PySpark chỉ tăng **`3.98x`** (tăng chậm hơn **2.35 lần**). Khi dữ liệu vượt quá RAM đơn máy (vài chục đến hàng trăm triệu dòng), Python đơn máy sẽ văng `MemoryError`, còn PySpark phân tán được ra nhiều node Worker. (`src/benchmark/pipeline_benchmark.py:run_scaling_curve_benchmark:420`).

### Câu 20: Vì sao phần phân nhóm khách hàng RFM bạn chọn thuần Spark SQL `NTILE(4)` thay vì thuật toán phân cụm học máy, và chọn SQLite 3 cho Serving Layer?
- **BLUF:** Theo nguyên tắc **KISS/YAGNI**:
  1. Với bài toán phân khúc RFM trên 3 chỉ số kinh doanh rõ ràng (`Recency`, `Frequency`, `Monetary`), hàm cửa sổ `NTILE(4)` trong thuần Spark SQL (`src/batch/batch_processor.py:124-179`) chia tứ phân vị minh bạch, cho kết quả ổn định theo quy tắc nghiệp vụ (`Champions` chiếm `80.83%` doanh thu) mà không kéo thêm thư viện học máy cồng kềnh khó kiểm soát tâm cụm.
  2. Tầng Serving chỉ phục vụ các bảng tổng hợp đã tính sẵn (dưới vài MB) cho Dashboard đọc đồng thời ở quy mô đồ án, nên **SQLite 3** (`sqlite3` có sẵn trong Python stdlib, lưu 14 bảng tại `data/serving_layer.db`) gọn nhẹ, zero-config và không lãng phí RAM cho một container CSDL riêng biệt.
