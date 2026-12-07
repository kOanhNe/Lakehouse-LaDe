# Notebook từ CSV đến ETA

Các ô trình bày đọc kết quả đã công bố. Bắt đầu bằng một lượt batch trên
dự án Docker thực hành có volume riêng. Dừng dự án đang dùng cùng cổng
trước khi mở dự án thực hành. Chạy các cell theo thứ tự trong từng kernel.

~~~powershell
docker compose -p lade-notebooks up -d --build jupyter
docker compose -p lade-notebooks exec -T jupyter python -m scripts.checks.capture_spark_fit
docker compose -p lade-notebooks exec jupyter jupyter server list
~~~

| Notebook | Đầu vào và nội dung quan sát |
| --- | --- |
| [00 · Audit](00_data_audit.ipynb) | CSV gốc, kiểm tra SHA-256, 17 cột, mã đơn và cờ chất lượng |
| [01 · Bronze](01_ingest_bronze.ipynb) | CSV, schema chuỗi, Delta trên MinIO và độ phủ khóa |
| [02 · Silver](02_transform_silver.ipynb) | Bronze, kiểu dữ liệu, hai đơn ví dụ, Silver và Rejected |
| [03 · Dimension](03_dim_courier_silver.ipynb) | Silver, shipper đổi vùng, khóa và khoảng hiệu lực SCD2 |
| [04 · Gold Fact và Spark](04_fact.ipynb) | Fact, nhãn fit, các vector, hệ số LR và cây GBT của batch thật |
| [05 · Serving](05_serving.ipynb) | Fact, baseline, KPI, bảng MySQL và run ID |
| [06 · ETA lúc nhận](06_eta_accept.ipynb) | CSV/Bronze, LightGBM batch, V3 đã khóa, 21 feature, conformal và điều phối |
| [07 · Protocol P](07_eta_paper.ipynb) | Quỹ đạo thật, cửa sổ, nhãn còn lại và giới hạn nhìn trước |

Lệnh capture tạo cả batch và artifact Spark cho Notebook 04. Notebook 06
dùng model V3 đã khóa và các ledger nghiệm thu. Notebook 07 đọc Bronze
và metric Protocol P của cùng batch. [Chuẩn bị artifact và chạy 18 bài](../docs/ml_hand_calculation.md#chạy-từ-clone-mới)

## Chạy từng tầng

Sửa logic trong các module dùng chung. Để ghi lại từng tầng, gọi hàm của
tầng đó trong một dự án Docker có kho riêng và chạy theo thứ tự. Batch và
các bài đọc mẫu dùng cùng schema và phép đối soát.

| Tầng | Hàm ghi |
| --- | --- |
| Bronze, Silver, Dimension, Fact | `ingest_bronze`, `transform_silver`, `build_dim_courier`, `build_star_dimensions`, `build_fact` |
| Spark baseline | `train_spark_baseline` |
| ETA tại lúc nhận và Protocol P | `build_eta_safe`, `build_eta_paper` |
| MySQL | `serve_to_mysql` |

[ETL](../src/lakehouse/etl.py) · [Spark baseline](../src/lakehouse/baseline.py) · [ETA batch](../src/eta/batch_eta.py) · [Serving](../src/lakehouse/serving.py)
