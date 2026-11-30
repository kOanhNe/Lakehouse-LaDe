# Pipeline Prefect + Dashboard

`flow.py` điều phối Bronze, Silver, courier SCD2, star dimensions, ETA-safe,
Protocol P, fact/baseline và serving MySQL. Khi khởi động, flow nạp các cell
`pipeline-step` từ notebook vào bộ nhớ. Mỗi task gọi hàm tương ứng.

Bước ETA tại lúc nhận công bố mô hình B + AOI + GPS với hàng chờ và lịch sử
gần đây trên cửa sổ validation cuối. Dashboard đọc mã mô hình, seed và mốc
chấm trong bảng metric. [Cách dựng mẫu và chọn nhãn](../docs/eta/training_data_lineage.md#35-so-sánh-rolling-origin-trên-cùng-mã-đơn)
Lưu notebook trước khi khởi động flow.
[Notebook chứa thân hàm](../notebooks/README.md#sửa-và-chạy-các-bước-notebook)

## Chạy một lần

Chuẩn bị các gói nén theo [README của dự án](../README.md#6-cài-đặt), rồi chạy từ thư mục gốc.

```powershell
docker compose up -d --build jupyter dashboard
docker compose exec jupyter python -u -m pipeline.flow
```

Xem trạng thái tại http://localhost:4200. Khi flow báo `Completed`, mở dashboard tại http://localhost:8501.

## Tuỳ chọn

- Chạy theo lịch bằng `docker compose exec -d jupyter python -m pipeline.flow --serve --cron "0 2 * * *"`.
- Đặt ngày cắt train/test cho baseline Spark bằng `--train-end 2022-09-15`.
- Đặt ngưỡng đơn chậm (phút) bằng `--late-threshold 480`. Mặc định dùng p90 của tập train.
- Thêm khoảng ETA Protocol B bằng `--eta-intervals 360`. Dùng `--eta-intervals` để lấy mốc mặc định 360 phút từ lúc nhận. Tùy chọn này dùng seed đầu tiên, tách riêng ngày dừng sớm và ngày conformal, rồi chấm cửa sổ phát triển cuối. Các bước đều dùng cùng dữ liệu Bronze đã chuyển sang pandas ở task ETA lúc nhận.

Pipeline ghi và đối soát bảng MySQL `eta_interval_metrics` trước khi lưu mô hình
ở `reports/eta/models/<run_id>.json`. Có thể đặt thư mục ghi khác qua
`ETA_INTERVAL_MODEL_DIR` trong môi trường của tiến trình chạy flow.
Bảng chứa số liệu tổng và theo cỡ lô, khung giờ, vùng và thời lượng thực tế.
Dashboard hiển thị bảng này theo mã lần chạy đã hoàn tất. Hạn 360 phút là mốc
minh họa trên tập phát triển của Yantai.
