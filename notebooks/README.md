# Demo V3

Mở V3_readonly.ipynb với thông tin đọc MinIO. Notebook dùng chung reader với quy trình đối chiếu và Streamlit. Không có bước huấn luyện hoặc công bố. Hướng dẫn trong pipeline/README.md.

## Bản lưu lịch sử GD3, không thực thi khi triển khai V3

# Thực hành từ nguồn đến dữ liệu phục vụ

Dùng Jupyter của Compose. Từ thư mục dự án, chạy `docker compose exec jupyter jupyter server list` để lấy URL dành cho máy của bạn. Mỗi notebook dùng kernel riêng, chạy các ô từ trên xuống.

| Notebook | Đầu vào | Điều kiện và kết quả |
|---|---|---|
| [00 · Kiểm kê](00_data_audit.ipynb) | CSV và cấu hình | Chạy độc lập, kiểm SHA-256, 17 cột, mã đơn và cờ chất lượng |
| [01 · Bronze](01_ingest_bronze.ipynb) | CSV và Bronze | Sau batch, so tập mã và schema chuỗi |
| [02 · Silver](02_transform_silver.ipynb) | Bronze, Silver, Rejected | Sau batch, tự tính hai ví dụ và đối chiếu mã |
| [03 · SCD2](03_dim_courier_silver.ipynb) | Silver và năm chiều | Sau batch, kiểm tra khoảng hiệu lực và vùng lịch sử |
| [04 · Fact](04_fact.ipynb) | Silver, Fact, dự báo Spark và MySQL | Sau batch, kiểm sáu khóa và tính lại MAE, RMSE từ Delta. Không cần tệp cây hoặc hệ số cũ |
| [05 · Serving](05_serving.ipynb) | Delta và MySQL | Sau batch, kiểm tra mã lượt chạy và chỉ số ngày, vùng, giờ |
| [06 · ETA](06_eta_accept.ipynb) | CSV, cấu hình và bộ dự báo ngoại tuyến | Chạy độc lập. Nếu chưa có thư mục mô hình, tự huấn luyện. Nếu có, kiểm chứng và dùng lại mô hình, dự báo và tóm tắt |

Bắt đầu từ [hướng dẫn cài đặt](../README.md). Với 01–05, cần lượt batch hoàn tất và không có lượt mới đang ghi bảng. Notebook 06 mặc định đọc hoặc tạo `reports/tlcn-runs/p50`. Đặt `LADE_MODEL_DIR` thành đường dẫn tuyệt đối trong container nếu dùng thư mục khác. Không cần hồ sơ cũ của v3.1.0.

~~~powershell
docker compose exec -T jupyter python -m pipeline.flow
docker compose exec -T jupyter python -m scripts.checks.run_notebooks --output reports/tlcn-runs/notebooks
~~~

Chọn thư mục đầu ra mới. Chương trình ghi bản đã thực thi riêng và dừng tại lỗi đầu tiên. Sau khi xử lý, dùng `--start 4` để chạy từ 04 nếu những notebook trước đã thành công. Không đưa URL đăng nhập, tệp mô hình hoặc bản đã thực thi lên Git.

### Tham chiếu theo bản Kiến trúc

Notebook 06 kiểm tra Bảng 4.8. Đơn 1213589 trong phần phát lại thuộc **Bảng 4.10**. Đọc theo số này nếu notebook cũ ghi 4.9. [Bảng 4.9](../docs/TLCN_ARCHITECTURE.md) là thí nghiệm 4/6/21 chạy riêng. Bảng 4.11 tổng hợp kết quả. Bản kèm hồ sơ chỉnh lý ở `reports/tlcn/chinh-ly-20261218/notebooks/` giữ nguyên các ô mã. Khi chạy, dùng môi trường và thư mục làm việc của notebook gốc.
