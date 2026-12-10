# Kịch bản bảo vệ Lakehouse-LaDe trong 5 phút

## Chuẩn bị trước buổi demo

Khởi động bộ dịch vụ mặc định theo [README](../README.md#6-cài-đặt).
Chạy trước batch và replay để buổi demo tập trung vào dữ liệu đọc lại
từ hệ thống. Lần build đầu cần tải dependency và có thể mất nhiều phút.
Demo dùng ba artifact V3 đã khóa tại `reports/v3/refactor/frozen-model`.
Chuẩn bị và đối chiếu SHA-256 theo [hướng dẫn artifact](ml_hand_calculation.md#chạy-từ-clone-mới).

```powershell
Get-FileHash data/delivery_yt.csv -Algorithm SHA256
docker compose exec -T jupyter python -u -m pipeline.flow
docker compose exec -T jupyter python -m scripts.checks.verify_delivery_operations --models reports/v3/refactor/frozen-model --output reports/v3/defense-demo --minio-prefix s3a://lakehouse/v3-defense
```

Dùng đường dẫn output mới cho mỗi demo hai mốc. Huấn luyện lại V3 là
lượt tái lập riêng với [thư mục output mới](../README.md#tái-lập-huấn-luyện-v3).
Hai tệp `demo_before.json` và `demo_after.json` nằm trong thư mục đầu ra.
Để xem snapshot đã lưu, chạy dashboard với đường dẫn tương ứng khi cổng
8501 trống.

```powershell
docker compose run --rm --no-deps --service-ports -e V3_REPLAY_DIR=/reports/v3/defense-demo/replay dashboard
```

Mở Streamlit ở `http://localhost:8501` và Prefect ở
`http://localhost:4200`. Giữ sẵn mã đơn `2707255` và hàng tương ứng
trong `example_lifecycle.csv`.

## Trình bày

| Thời gian | Màn hình | Nội dung |
| --- | --- | --- |
| 0:00–0:45 | CSV hoặc Notebook 00 | Một dòng là một đơn có mã duy nhất. Hai timestamp trong CSV sẽ được phát thành hai sự kiện ở luồng incremental. |
| 0:45–1:45 | Prefect và **Phân tích lịch sử** | Chỉ ra lượt batch hoàn tất, số dòng Bronze/Silver/Rejected/Fact và đối chiếu tổng serving 206.062 đơn hợp lệ. |
| 1:45–2:45 | **Kết quả Prefect trên CSV lịch sử** và `frozen-model/summary.json` | Batch Dashboard có MAE **107,62 phút** trung bình ba seed trên 7.610 đơn. Mở `summary.json` để trình bày **94,85 phút** của Phase 1 P50 trên 12.504 nhãn và độ phủ khoảng 80% là 83,08%. |
| 2:45–3:45 | `demo_before.json` và **Điều phối mô phỏng** | Mốc 10:00 có 383 đơn mở, 372 dự đoán được ghi và 20 đơn được đề xuất. Đến mốc cuối, 372 dự đoán đã được đối soát và MAE P50 của nhóm này là **140,09 phút**. |
| 3:45–5:00 | Tra mã `2707255` | Đọc giờ nhận 09:52, giờ ghi dự đoán 10:00, giờ giao hôm sau và mốc đối soát. Tính tay `abs(1.945 − 1.396,61) = 548,39` phút rồi đối chiếu bảng. |

Dashboard làm tròn MAE của lượt batch thành **1 giờ 48 phút** và MAE
của Operations thành **2 giờ 20 phút**. Thẻ gộp ba cửa sổ trên mục ETA
là benchmark rolling lịch sử. Ba giá trị trong kịch bản có phạm vi
chấm và cách tổng hợp riêng. [Kết quả nghiệm thu](v3_acceptance.md)

Chốt phạm vi của demo ở replay CSV theo mốc. Thời điểm dự đoán trong
log là lúc công bố trên đồng hồ replay. Sự kiện giao quan sát sau đó
mới đi vào Evaluation. Mốc 360 phút là hạn minh họa từ lúc nhận.

## Nếu demo gặp lỗi

| Hiện tượng | Thao tác |
| --- | --- |
| Jupyter hoặc Prefect chưa sẵn sàng | Xem `docker compose ps -a` và health của Prefect. Kiểm tra `minio-init` đã thoát với mã 0. |
| Analytics hiện trạng thái chưa hoàn tất | Mở flow đã ghi nhận trong Prefect, tìm bước lỗi và chạy lại batch. Chỉ trình bày số liệu từ lượt `COMPLETED`. |
| Operations báo snapshot cũ hoặc batch dở | Chạy `pipeline.delivery_operations_flow` ở mốc cần công bố với cùng checkpoint và artifact. Giữ nguyên namespace của checkpoint. |
| Đang demo ở mốc cuối và danh sách ưu tiên trống | Dùng tra cứu đơn để hiển thị ETA đã ghi và kết quả giao. Dùng `demo_before.json` để giải thích danh sách ca đầu. |
| Nhập mã không có kết quả | Kiểm tra mã và mốc đang hiển thị. Mỗi đơn chỉ xuất hiện trong snapshot sau khi nguồn đã có sự kiện tương ứng. |
| Hai ứng dụng tranh cổng 8501 | Dừng container dashboard đang chiếm cổng trước khi chạy lệnh dashboard trỏ vào thư mục demo. |

Nếu hạ tầng chưa phục hồi kịp, trình bày JSON/CSV và ảnh chụp thật của
lượt nghiệm thu đã lưu. Ghi rõ mốc của bằng chứng đang xem. [Nghiệm thu V3](v3_acceptance.md)
