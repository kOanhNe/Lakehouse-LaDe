# Trạng thái triển khai

Đợt ổn định này dựa trên commit `488db2e`. Prefect chạy tám bước
từ Bronze đến MySQL. Prefect nạp thân hàm từ các cell `pipeline-step` của notebook khi khởi động. [Notebook nguồn](../notebooks/README.md#sửa-và-chạy-các-bước-notebook)

## Hợp đồng dữ liệu

| Tầng | Kiểm tra |
|---|---|
| Bronze | Header LaDe-D đúng thứ tự, khóa `order_id` có giá trị và duy nhất. Sau khi ghi, đối soát khóa với CSV đã đọc. |
| Silver và Rejected | Đọc lại Delta để đối soát từng khóa với Bronze. Mỗi khóa phải xuất hiện đúng một lần trong hợp của hai bảng. Kiểm tra timestamp, thời lượng và lý do từ chối. |
| Courier SCD2 và star schema | Ghép lịch sử theo ngày nhận trong khoảng hiệu lực đầu đóng, cuối mở. Kiểm tra grain và khóa ngoại region, AOI, ngày nhận, ngày giao và giờ. |
| Fact và serving | Đối soát khóa giữa Silver và fact đã ghi. So sánh số dòng DataFrame với số dòng đọc lại từ MySQL và xác nhận mã lần chạy. |

Silver giữ các dòng có timestamp hợp lệ và thời lượng dương. Giá trị quá 24 giờ
hay khoảng cách lớn hơn 50 km được gắn cờ. Báo cáo Spark dùng ngưỡng 24 giờ
để tách lát sau dự đoán.
Với CSV Yantai có SHA-256
`aa5bca7fdaa8c89d4ab50a2ed2b94fb09f608acc49fc1108a1a612e9c0f5a7ad`,
các số tham chiếu là 206.431 Bronze, 206.062 Silver và 369 Rejected. Pipeline
tính số đối soát từ dữ liệu đã đọc và dùng khóa thực tế để kiểm tra.

## Công bố lần chạy và khôi phục

`lakehouse_pipeline_runs` lưu từng lần thử cùng ID Prefect, bước, trạng thái và
thời gian UTC. Khóa MySQL ở một kết nối riêng giữ quyền ghi trong toàn bộ flow.
Một flow thứ hai nhận lỗi nếu khóa đang được giữ. Flow báo `COMPLETED` sau khi
serving ghi xong và đọc lại thành công. Khi một bước hết lượt retry, nhật ký ghi
`FAILED`. Khi kết nối giữ khóa biến mất, dashboard nhận diện lần `RUNNING` là
`INTERRUPTED`. Lần chạy kế tiếp ghi trạng thái gián đoạn vào nhật ký.

Dashboard kiểm tra trạng thái trước và sau khi đọc các bảng. Biểu đồ chỉ xuất hiện
khi lần mới nhất đã hoàn tất và mọi dòng trong các bảng bắt buộc cùng mang mã
lần chạy đó. Mục ETA lúc nhận dùng bảng tùy chọn `eta_interval_metrics` có cùng
mã lần chạy. Nếu thất bại, đọc log theo ID Prefect và chạy lại toàn bộ flow.

Các bảng vẫn ghi đè riêng lẻ. Truy vấn trực tiếp Delta, MySQL hoặc Metabase có thể
đọc dữ liệu ghi dở. Các notebook chạy riêng cần tránh thời gian Prefect đang ghi
và phải chạy lại flow để công bố dashboard. Trang dashboard đã mở kiểm tra lại
trạng thái khi bấm làm mới.

## Kiểm thử

Lệnh và yêu cầu môi trường nằm trong [README](../README.md#10-kiểm-tra-và-test).
Chạy marker `not integration` trước. Bộ unit kiểm tra hợp đồng nguồn, phân tách
Silver/Rejected, SCD2, các khóa dimension, fact, tổng hợp serving, trạng thái
dashboard và các phụ thuộc tương lai của Protocol P.

Kiểm thử của benchmark Protocol B cắt CSV Yantai tại 15/08/2022 và ẩn các lần
giao sau mốc cắt. AOI, GPS, hàng chờ và lịch sử của các đơn nhận trước mốc
khớp với giá trị từ toàn bộ file. Phép tính trực tiếp trên 400 đơn cũng khớp
14 trường trạng thái và lịch sử đã kiểm tra.

Unit test xác nhận đơn có giờ nhận trước `available_from` bị từ chối ngay.
Một ca mô phỏng lỗi ghi bảng khoảng ETA kiểm tra thư mục mô hình vẫn trống.

Bộ integration cần Spark/Delta, MinIO, MySQL và API Prefect. Nó chạy flow với
CSV mẫu và namespace riêng, tạo lỗi sau khi một bảng serving đã được ghi, xác
nhận lần lỗi bị ẩn và chạy lại để đối chiếu grain, khóa và mã xuất dữ liệu.
Lượt đầu bật khoảng ETA để kiểm tra tệp mô hình và bảng MySQL. Lượt phục hồi
dùng cấu hình mặc định để kiểm tra dashboard bỏ qua bảng khoảng ETA thuộc lượt cũ.
Một kiểm thử khác dùng kết nối MySQL thật để kiểm tra tranh chấp khóa, nhận biết
mất kết nối và ghi nhận lần chạy bị gián đoạn.

Kết quả kiểm thử của bản ETA lúc nhận được ghi dưới đây.

| Kiểm tra | Kết quả |
|---|---|
| Unit trên Windows, Python 3.12 | 55 đạt, gồm kiểm tra mốc giờ, ngân sách chọn đơn và tiêu chí của replay điều phối. Bỏ qua 8 kiểm thử cần Spark. |
| Unit trong container Jupyter, `pytest -m "not integration" -q` | 55 đạt, gồm 8 kiểm thử Spark, ở đợt kiểm thử trước. |
| Notebook 06 với CSV Yantai | Tính tay và tổng lá cây khớp dự đoán điểm. Đơn 1818091 cho cùng kết quả khi dự đoán theo lô và khi nạp mô hình để dự đoán riêng. Cận 80%, hạn P90 và cờ trễ khớp phép tính tay. |
| Dashboard Streamlit | Đã mở phần ETA trên Edge với hai CSV benchmark thật. Kiểm tra số gộp, bảng ba cửa sổ, khoảng tin cậy, mốc vùng–giờ và hạn P90 tính từ lúc nhận. AppTest dùng snapshot MySQL mô phỏng để kiểm tra chi tiết của bảng cùng mã và khác mã lượt chạy. |
| Bước ETA với Spark/Delta | Ghi và đọc được dự đoán, metric validation và mã lần chạy từ Delta cục bộ. Hàm ghi MySQL dùng bộ thay thế để kiểm tra bảng và dòng nhận được. |
| Integration với Prefect, MinIO và MySQL | 2 đạt trong bộ dịch vụ riêng ở đợt kiểm thử trước. Lượt đầu ghi metric khoảng ETA và lưu mô hình. Sau lượt chèn lỗi ghi serving, lượt phục hồi hoàn tất và dashboard bỏ qua bảng khoảng ETA cũ. Kiểm thử khóa MySQL cũng đạt. |
| Đối soát nguồn Yantai bằng Spark | SHA-256 khớp. 206.062 khóa có nhãn hợp lệ ghép được với đặc trưng Bronze. Ngày cắt 01/10/2022 cho 169.412 nhãn fit và 36.625 đơn thuộc tập chấm. Khi che 25 nhãn xuất hiện muộn, hai đặc trưng `courier_completed_*` trùng trên cả 169.736 truy vấn Bronze trước ngày cắt. |
| Cấu hình và nguồn notebook | Compose, `config/schema.yaml` và các cell định nghĩa hợp lệ. |

Ở đợt ổn định trước khi chuyển đường dẫn, hai kiểm thử integration đã đạt. Đối
soát chỉ đọc khi đó xác nhận SHA-256 của CSV trên MinIO khớp bản đăng ký. Delta
có 206.431 Bronze, 206.062 Silver, 369 Rejected và 206.062 fact. Tổng đơn
serving MySQL khớp Silver.

## Kết quả ETA

Kết quả Protocol P đã lưu dùng thiết kế tái lập LaDe.
[Audit leakage](eta/leak_inventory.md#audit-protocol-p) ghi rõ các phụ thuộc của
`spd`, `ntodo`, `rank`, quỹ đạo đã làm sạch và cách chọn cửa sổ. Hai phép thử
phản thực tế kiểm tra sự phụ thuộc của đặc trưng. Metric hiện tại mô tả kết quả
tái lập ngoại tuyến trên cohort của Protocol P.

Prefect dùng `protocol_b_queue_history` cho ETA lúc nhận. Mô hình lấy các sự kiện
trước truy vấn, fit bằng nhãn có trước cửa sổ hiệu chỉnh và công bố validation
cuối. Kết quả phát triển qua ba cửa sổ và ba seed cho MAE 104,16 phút và
ACC@30 31,88%. Các cửa sổ này đã dùng để chọn đặc trưng.
Đối chứng Spark LR/GBT chạy trên cùng các đơn, mốc nhận và bộ đặc trưng B.
GBT giữ 1 cây khi dừng sớm. Sau khi chọn số cây theo tập hiệu chỉnh, cả
ba cửa sổ dùng 80 cây, step size 0,10 và độ sâu 6. MAE benchmark giảm từ
127,41 xuống 126,39 phút. Baseline Spark của notebook 04 dùng 40 cây,
step size 0,10 và độ sâu 5 với bộ đặc trưng riêng từ Bronze và Fact. Dashboard
đọc MAE của lần chạy pipeline trên mọi đơn có nhãn hợp lệ từ ngày cắt và
trình bày lát ≤24 giờ riêng. Holdout trong báo cáo lịch sử thuộc cấu hình
B + AOI + GPS. Bản hàng chờ hiện có điểm trên các cửa sổ phát triển.
[Nguồn mẫu và kết quả](eta/training_data_lineage.md#35-so-sánh-rolling-origin-trên-cùng-mã-đơn)

Benchmark `--intervals` đo P10/P50/P90, khoảng 80% và hạn P90 đã hiệu chỉnh trên
ba cửa sổ phát triển, kèm pinball loss và độ phủ theo lát. Prefect có tùy chọn
`--eta-intervals` để công bố metric trên cửa sổ cuối và lưu mô hình theo mã lần
chạy. Notebook 06 nạp lại mô hình và đối chiếu một đơn chỉ từ dữ liệu lúc nhận.
[Kết quả và cách chạy](eta/analysis_limits.md#7-khoảng-eta-lúc-nhận-đơn)
