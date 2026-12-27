# Kết quả thực nghiệm Lakehouse-LaDe TLCN

**Kết quả v3.** [Hai phương pháp theo từng kỳ](eta/v3-folds.csv) · [Gộp theo đơn](eta/v3-pooled.csv) · [Ablation](eta/v3-ablation.csv). Tính từ lượt huấn luyện độc lập F1–F4 bằng scripts.ml_run và kiểm tra bằng scripts.ml_verify. Lượt batch F3 có ID riêng.

**Hồ sơ lịch sử.** Các tệp ETA sáu cấu hình không có tiền tố v3- được bảo toàn từ v2. Quy trình v3 tạo hai phương pháp trong thư mục đầu ra mới. [Cách tái lập](../ml.md).

Các tệp ở đây là số liệu tổng hợp từ hồ sơ thực nghiệm TLCN tháng 12/2026, được giữ nguyên khi nhập vào kho mã. Dữ liệu Yên Đài dùng cho thực nghiệm có SHA-256 được đăng ký cùng dự án. [SHA-256 CSV](../../config/source.sha256)

| Thực nghiệm | Kết quả | Điều kiện đối chiếu |
|---|---|---|
| Lịch sử vùng và số dư | [SCD2](data/scd2.json), [đối soát theo ngày](data/daily-balance.json), [độ nhạy ngưỡng](data/thresholds.csv) | Vùng hoạt động được suy ra từ đơn. Đối chiếu số dư trong 189 ngày và giữ riêng ngày nhận, ngày giao |
| CSV, Delta Fact và Gold | [Tổng hợp](serving/summary.csv), [điều kiện đo](serving/protocol.json) | Một lượt làm nóng, năm lượt đo. Các hàng `total_*` gồm thời gian đọc và tính từng truy vấn riêng |
| pandas và Spark | [Tổng hợp](pandas-spark/summary.csv), [điều kiện đo](pandas-spark/protocol.json) | Một máy, Spark local[2]. Có tác vụ huấn luyện chạy đồng thời trong lần đo này |
| pandas và Spark khi máy rảnh | [Tổng hợp](pandas-spark-idle/summary.csv), [điều kiện đo](pandas-spark-idle/protocol.json) | Phép đo riêng trên máy nhàn rỗi. Giữ các kết quả tách theo điều kiện |
| Dự đoán tại lúc nhận | [F1](eta/F1.csv), [F2](eta/F2.csv), [F3](eta/F3.csv), [F4](eta/F4.csv), [gộp theo đơn](eta/pooled.csv), [đối chứng nhóm biến](eta/ablation.csv) | Cùng seed 42. Chỉ chấm nhãn thời lượng dương. Các kỳ đều đã được khảo sát khi phát triển |

Kết quả thời gian phục vụ gắn với lượt công bố ghi trong điều kiện đo. Lượt nghiệm thu dùng revision `e258aadd5cf61de1abbbcf6b06254535e18caf50`. Các kiểm tra phiên bản đối chiếu SHA-256 của 26 tệp thực thi theo manifest. Số đo thời gian phụ thuộc máy, tải và cách đọc. Kết quả ETA mô tả các kỳ lịch sử trong CSV.

Lệnh tái lập có trong [hướng dẫn kiểm chứng](../reproducibility.md) và [hướng dẫn ETA](../ml.md). Mỗi lần chạy sinh đầu ra riêng.
