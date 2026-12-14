# Vận hành batch TLCN

Chạy trong [môi trường Compose của dự án](../README.md). Các tác vụ trong [flow.py](flow.py) nối tuần tự và dùng chung SparkSession. Lệnh mặc định đọc CSV tại `s3a://lakehouse/delivery_yt.csv` nếu có, sau đó mới tìm bản trong thư mục data. Dùng bucket mới khi nghiệm thu để tránh đọc nhầm nguồn.

~~~powershell
docker compose exec -T jupyter python -m pipeline.flow
~~~

| Bước | Đầu ra và kiểm tra |
|---|---|
| 1. Bronze | CSV khớp hợp đồng và mỗi mã đơn xuất hiện đúng một lần |
| 2. Silver | Kiểu dữ liệu, thời lượng, cờ, lý do loại và đối soát hợp hai tập |
| 3. Courier SCD2 | Phiên bản với khóa duy nhất, đúng một bản hiện tại mỗi shipper |
| 4. Star Dimensions | Vùng, AOI, ngày và giờ |
| 5. ETA nhận đơn | Protocol B từ Bronze, dự báo seed đầu và chỉ số từng seed |
| 6. Gold Fact | Kiểm tra khóa Fact, mô hình Spark và ngưỡng theo dõi |
| 7. Serving | Tổng hợp, ghi JDBC và đọc lại từng bảng |

Ngày cắt mặc định là 01/10/2022. `--train-end YYYY-MM-DD` thay mốc cắt của Spark. `--late-threshold` đặt ngưỡng theo phút thay cho P90 xấp xỉ. Giữ mặc định khi so với báo cáo. `--serve` mở tiến trình chạy theo lịch, chỉ dùng khi cần. Không khởi động lịch trong buổi demo.

## Khi một lượt bị gián đoạn

[run_state.py](run_state.py) giữ khóa MySQL trên kết nối riêng và ghi mã Prefect, mã công bố, trạng thái, bước cuối và thời gian. Nếu kết nối mất khóa khi trạng thái còn RUNNING, dashboard coi lượt đó là gián đoạn. Lượt kế tiếp đánh dấu INTERRUPTED và tạo mã mới.

Chỉ đọc kết quả khi lượt mới nhất COMPLETED và mọi bảng yêu cầu có cùng mã. MySQL ghi đè từng bảng, không có giao dịch chung cho toàn bộ lượt. Nếu một bước lỗi, xem log của đúng flow, kiểm tra dịch vụ và chạy lại cả batch. Không xóa volume. [Đối soát lần chạy lại](../scripts/checks/verify_batch.py) đọc phiên bản Delta cũ và mới, so đa tập sau khi bỏ các trường định danh lượt chạy, rồi so checksum từng bảng MySQL.

## Phát lại lịch sử

[Replay](../docs/incremental_etl.md) là minh họa riêng. Chương trình dùng thư mục checkpoint độc lập và không thay đổi bảng batch.
