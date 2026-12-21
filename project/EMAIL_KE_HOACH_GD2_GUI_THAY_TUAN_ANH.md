# Bản Thảo Email Gửi Thầy Đỗ Tuấn Anh (Kế Hoạch Giai Đoạn 2 & Báo Cáo Tuần 13–15)

- **Người nhận:** `anhdt@soict.hust.edu.vn` (TS. Đỗ Tuấn Anh)
- **Cách gửi khuyến nghị:** Xóa bản nháp trống cũ lưu ngày 30/11 trên Outlook, soạn **Thư mới** (hoặc chọn *Sửa tiêu đề* khi trả lời luồng ngày 30/11) với đúng tiêu đề bên dưới để Thầy dễ nhận diện kế hoạch và cập nhật cột `T13–T15` trên bảng theo dõi.
- **Lưu ý:** *Đây là bản thảo để bạn kiểm tra lại trước khi tự bấm gửi trên Outlook.*

---

**Tiêu đề:** `[Project 1 - 20261] Kế hoạch triển khai Giai đoạn 2 & Báo cáo tiến độ (Tuần 13–15) - Đặng Minh Quân - 202416323`

Kính gửi Thầy Đỗ Tuấn Anh,

Em cảm ơn Thầy đã phản hồi email ngày 30/11 và tạo điều kiện để em chủ động đề xuất nội dung cho Giai đoạn 2 của học phần Project 1. Em xin lỗi Thầy vì phản hồi chậm hơn dự kiến; trong hai tuần vừa qua (từ 30/11 đến nay, tương ứng Tuần 13–14), em đã tập trung dựng trước bản thử nghiệm chạy thật trên dữ liệu >1 triệu bản ghi để khi gửi Thầy bản kế hoạch này là có thể demo trực tiếp ngay ạ.

Thực hiện theo hướng dẫn của Thầy, em xin phép gửi tới Thầy bản **Kế hoạch triển khai Giai đoạn 2 & Báo cáo tiến độ Tuần 13–15** theo định hướng **Data Engineering & Phân tích Đồ thị phân tán** như sau:

### 1. Tên đề tài thống nhất (khớp bảng theo dõi)
**Xây dựng Data Pipeline phân tán phục vụ xử lý và phân tích dữ liệu mạng lưới quy mô lớn (sử dụng Apache Spark & GraphFrames)**  
*(Ứng dụng trên mạng lưới đồng mua hàng Thương mại điện tử)*

### 2. Kiến trúc và các phân hệ kỹ thuật chính
Hệ thống sử dụng **Python 3.10+, Apache Spark 3.5.3, GraphFrames 0.8.3, Apache Parquet (Snappy), PostgreSQL/SQLite và Streamlit**, gồm 4 khối chức năng:
1. **Tầng Thu thập & Lưu trữ Lakehouse 3 tầng:** Xử lý 1,050,000 dòng giao dịch giỏ hàng thương mại điện tử (~394,715 giỏ hàng, 2,000 sản phẩm), tự động làm sạch lỗi dữ liệu (giá âm, khuyết danh mục, trùng dòng) và tổ chức lưu trữ hướng cột Parquet + Snappy phân vùng theo thời gian (`year=/month=/`).
2. **Tầng Xử lý Lô (Spark SQL & MLlib):** Tổng hợp chỉ số kinh doanh (doanh thu, Top 10 sản phẩm, trạng thái đơn) bằng Catalyst Optimizer và phân khúc khách hàng RFM bằng thuật toán **K-Means**.
3. **Phân hệ Trọng tâm — Phân tích Đồ thị Đồng mua hàng (GraphFrames 0.8.3):**
   - Mô hình hóa dữ liệu giỏ hàng thành đồ thị có hướng $G = (V, E)$ qua phép *Half-Matrix Self-Join* phân tán kèm bộ lọc Support & Lift (`|V|=2,000`, `|E|=29,549`).
   - Triển khai 3 thuật toán cốt lõi: **PageRank** (xác định sản phẩm dẫn dắt), **Label Propagation (LPA)** (phát hiện cộng đồng sản phẩm mua chung), và **2-Hop Motif Finding** `(a)-[e1]->(b); (b)-[e2]->(c); !(a)-[]->(c)` (gợi ý sản phẩm bán chéo bắc cầu).
4. **Đánh giá hiệu năng (Dual Benchmark) & Trực quan hóa:**
   - Benchmark lưu trữ (Raw CSV vs Parquet vs Partitioned Parquet) về thời gian truy vấn và giảm dung lượng I/O quét.
   - Benchmark xử lý đồ thị giữa **Spark GraphFrames** (tinh chỉnh Cache `MEMORY_AND_DISK` & Shuffle Partitions 4/8/32) và **NetworkX đơn luồng**, kèm giao diện Dashboard tương tác trực quan hóa mạng lưới Ego-Network của từng sản phẩm.

### 3. Tiến độ Tuần 13–15 & Kế hoạch hoàn thiện nước rút (09/12 – 23/12/2026)
- **Kết quả đã thực hiện (Tuần 13–14, 30/11 – 08/12):**
  - Hoàn thiện hạ tầng **Apache Spark 3.5.3 + GraphFrames 0.8.3** (cả Local và Docker Compose 1 Master + 2 Workers).
  - Chạy thực nghiệm thành công pipeline **1,050,000 bản ghi** (`95.11 MB` CSV $\rightarrow$ `23.45 MB` Partitioned Parquet), hoàn thiện các module **PageRank, LPA (11 cụm), 2-Hop Motif (10,000 gợi ý)**, bảng kiểm thử tự động `pytest` và giao diện Streamlit 4 Tab.
- **Kế hoạch Tuần 15–16 (09/12 – 23/12/2026):**
  - **09/12 – 15/12:** Xin gặp Thầy trực tiếp để demo sản phẩm đang chạy, đối soát các chỉ số benchmark và tiếp thu góp ý chỉnh sửa.
  - **16/12 – 23/12:** Kiểm thử lại trên cụm Spark Docker, hoàn thiện báo cáo kỹ thuật và slide chuẩn bị bảo vệ theo lịch của Bộ môn.

Nếu lịch làm việc của Thầy thuận tiện trong tuần tới, em kính mong Thầy sắp xếp cho em xin một buổi gặp ngắn (khoảng 15–20 phút) tại phòng Bộ môn **P601 - B1** để em trình bày trực tiếp sản phẩm đang chạy và nhận nhận xét từ Thầy ạ.

Em xin trân trọng cảm ơn Thầy!

Kính thư,  
**Đặng Minh Quân**  
MSSV: `202416323`  
Lớp Khoa học Máy tính (IT1 01 - K69) — SoICT, Đại học Bách khoa Hà Nội
