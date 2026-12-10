# Lakehouse-LaDe

Đồ án Data Engineering xử lý dữ liệu giao hàng LaDe-D tại Yantai. Người xem
có thể kiểm tra từng bảng từ CSV tới Dashboard, xem ETA và theo dấu đơn
trong replay. [Nghiệm thu V3](docs/v3_acceptance.md) · [Kịch bản bảo vệ](docs/demo_guide.md)

## 1. Bài toán

| Hướng phân tích | Mốc và đầu ra |
| --- | --- |
| Batch Lakehouse | Chất lượng dữ liệu, KPI, Star Schema và lịch sử vùng của shipper |
| Protocol B và V3 | Thời lượng từ lúc nhận. Bản batch và bản V3 dùng tập chấm riêng |
| Protocol P | ETA còn lại từ một lần giao xong. Kết quả tái lập offline LaDe |
| Spark LR/GBT | Baseline thời lượng giao trên Fact sau ngày cắt |
| Operations | Replay, ghi dự đoán, kiểm tra kết quả sau giao và danh sách theo dõi |

## 2. Kiến trúc

~~~mermaid
flowchart LR
    CSV[CSV Yantai] --> B[Bronze Delta]
    B --> S[Silver và Rejected Delta]
    S --> G[Gold Fact và Dimension]
    B --> M[Spark LR/GBT và LightGBM]
    G --> M
    G --> JDBC[MySQL Serving]
    M --> JDBC
    JDBC --> UI[Streamlit]
    CSV --> R[Event Replay và Checkpoint]
    R --> O[Bronze Events và Silver Order State]
    O --> E[Prediction Log và Evaluation]
    E --> UI
    P[Prefect] -. điều phối .-> B
    P -. điều phối .-> R
~~~

Spark xử lý các bảng Delta trên MinIO. Prefect theo dõi thứ tự, retry và
run ID. Jupyter đọc dữ liệu cùng các hàm Python với Prefect. Benchmark
LightGBM chạy sau khi chuyển các cột cần thiết từ Spark sang pandas.

## 3. Cấu trúc

| Thư mục | Nội dung |
| --- | --- |
| data/, config/ | CSV 17 cột, schema và cấu hình nghiên cứu |
| notebooks/ | Tám bài thực hành theo tầng và bài tính tay ML |
| src/lakehouse/ | Đường dẫn, ETL, Spark baseline, Serving, replay và điều phối |
| src/eta/ | Feature theo thời điểm, model, khoảng ETA và Protocol P/B |
| pipeline/, dashboard/ | Prefect flow và Streamlit |
| scripts/, tests/ | Lệnh kiểm chứng, tái lập nghiên cứu và kiểm thử |
| reports/, docs/ | Kết quả, nguồn dữ liệu, giới hạn và hồ sơ nghiệm thu |

[Schema và ý nghĩa cột](docs/data_dictionary.md) · [Nguồn dữ liệu huấn luyện](docs/eta/training_data_lineage.md)

## 4. Mở notebook

Chạy batch một lượt trong dự án Docker dành riêng cho thực hành để có các
bảng Delta và MySQL, sau đó lấy URL Jupyter. Notebook xem dữ liệu đã ghi
và đối chiếu với hàm xử lý dùng chung. Các bài ML dùng artifact có nguồn
gốc xác minh. [Thứ tự 00–07 và điều kiện chạy](notebooks/README.md) · [Bài tính tay](docs/ml_hand_calculation.md)

## 5. Kết quả tham chiếu V3

| Phép đo | Kết quả nghiệm thu |
| --- | --- |
| Bronze / Silver / Rejected / Fact | 206.431 / 206.062 / 369 / 206.062 dòng |
| Courier SCD2 / Region / AOI / Date / Hour | 226 / 17 / 8.152 / 189 / 24 dòng |
| Batch Protocol B | MAE 107,25 phút seed 42, 107,62 phút trung bình ba seed trên 7.610 nhãn |
| Phase 1 V3 P50 | MAE 94,85 phút trên 12.504 nhãn, khoảng 80% phủ thực nghiệm 83,08% |
| Operations | P50 MAE 140,09 phút trên 372 đơn đã đối soát |

Kết quả trên ghi nhận các lần chạy V3. [Hồ sơ nghiệm thu](docs/v3_acceptance.md) · [Rà soát độc lập](docs/independent_review.md)

## 6. Cài đặt

Mở Docker Desktop và chạy trong thư mục gốc. SHA-256 của CSV đăng ký
nằm trong [config/prereg.yaml](config/prereg.yaml).

~~~powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
Get-FileHash data/delivery_yt.csv -Algorithm SHA256
docker compose up -d --build
docker compose ps -a
~~~

MinIO, MinIO Init, Jupyter/Spark, MySQL, Prefect và Streamlit chạy mặc định.
Hive/Thrift hoặc Metabase được bật khi dùng profile tương ứng. Để build
Hive/Thrift cần ba archive Hadoop 3.3.6, Hive 2.3.10 và Spark 3.5.3 ở gốc
repo. [Danh sách archive trong tài liệu bản nghiệm thu](https://github.com/kOanhNe/Lakehouse-LaDe/blob/758e0f1be9493d654240759bf020f736cab7a293/README.md#64-khởi-động-chế-độ-đầy-đủ-tùy-chọn)

~~~powershell
docker compose --profile hive up -d --build lakehouse
docker compose --profile bi up -d metabase
~~~

## 7. Chạy batch, replay và điều phối

~~~powershell
docker compose exec -T jupyter python -m pipeline.flow
docker compose exec jupyter jupyter server list
~~~

Thứ tự batch là Bronze → Silver → Courier SCD2 → Star Dimensions → ETA
Batch → Protocol P → Gold Fact và Spark baseline → MySQL. Xem Prefect tại
[localhost:4200](http://localhost:4200), Jupyter tại [localhost:8888](http://localhost:8888)
và Dashboard tại [localhost:8501](http://localhost:8501). MinIO Console
dùng cổng 19001. MySQL ở cổng 3306.

Replay riêng dùng một thư mục checkpoint mới. Demo Operations dùng
artifact V3 đã khóa và đã kiểm SHA-256 tại `reports/v3/refactor/frozen-model`.
[Chuẩn bị artifact](docs/ml_hand_calculation.md#chạy-từ-clone-mới)

~~~powershell
docker compose exec -T jupyter python -m lakehouse.replay --source data/delivery_yt.csv --warehouse reports/v3/replay-check --until 2022-09-13T10:00:00 --verify
docker compose exec -T jupyter python -m pipeline.delivery_operations_flow --source data/delivery_yt.csv --warehouse reports/v3/replay --models reports/v3/refactor/frozen-model --until 2022-09-13T10:00:00 --batch-hours 2400 --minio-prefix s3a://lakehouse/v3-operations --verify
~~~

[CLI và tùy chọn batch](pipeline/README.md) · [Incremental ETL](docs/incremental_etl.md) · [Delivery Operations](docs/delivery_operations.md)

### Tái lập huấn luyện V3

Khi cần kiểm lại quá trình huấn luyện, đặt output vào một thư mục mới.
Đường dẫn model của demo vẫn trỏ tới artifact đã khóa.

~~~powershell
docker compose exec -T jupyter python -m scripts.experiments.run_eta_v3 --output reports/v3/reproduced-models
~~~

## 8. Giới hạn

MAE 94,85 phút của Phase 1 V3 là kết quả trên cửa sổ phát triển Yantai.
Chưa có holdout độc lập chưa từng được xem hoặc bằng chứng tổng quát hóa
sang dữ liệu doanh nghiệp mới. Protocol P còn các phụ thuộc nhìn trước
đã công bố. Cờ 360 phút và lựa chọn 20 đơn phục vụ replay, với hiệu quả
can thiệp thực tế chưa được đo. Kết quả Chongqing giới hạn ở mô hình
huấn luyện lại và cohort của nghiên cứu đó.
[Giới hạn, leakage và nghiên cứu đối chứng](docs/eta/analysis_limits.md)

MySQL ghi từng bảng serving riêng lẻ. Truy vấn trực tiếp có thể thấy dữ
liệu đang cập nhật. Dashboard kiểm tra run ID và trạng thái lúc bắt đầu
và sau khi đọc để chỉ hiển thị dữ liệu của một lượt hoàn tất.

## 9. Kiểm tra và test

~~~powershell
docker compose config --quiet
docker compose exec -T jupyter python -m scripts.checks.validate_schema
docker compose exec -T jupyter python -m scripts.checks.check_project
docker compose exec -T jupyter pytest -m "not integration" -q
docker compose exec -T jupyter pytest -m integration -q
~~~

Chạy integration và notebook ghi bảng trên dự án Compose có volume riêng.
Giữ thư mục kết quả và artifact V3 làm bằng chứng tham chiếu.
