# Lakehouse-LaDe — Phân tích giao hàng và dự đoán ETA

**Data Engineering · Last-mile Delivery Analytics · Machine Learning**

Lakehouse-LaDe là đồ án Kỹ thuật dữ liệu xây dựng một hệ thống xử lý dữ liệu giao hàng chặng cuối, từ tệp CSV đến kho dữ liệu, dashboard phân tích và mô hình dự đoán thời gian giao hàng (ETA — Estimated Time of Arrival).

Hệ thống hướng đến người quản lý và điều phối giao hàng: giúp họ hiểu hiệu suất trong quá khứ, ước tính thời lượng giao hàng và nghiên cứu cách ưu tiên kiểm tra những đơn có nguy cơ trễ. Đây là nguyên mẫu nghiên cứu trên dữ liệu lịch sử LaDe-D, chưa phải dịch vụ giao hàng thời gian thực đã triển khai tại doanh nghiệp.

| Dữ liệu chính | Đơn hợp lệ | Phạm vi | Sản phẩm |
| :--- | :--- | :--- | :--- |
| 206.431 đơn, 17 cột | 206.062 đơn | Yantai, Trung Quốc · 2022 | Lakehouse, dashboard và mô hình ETA |

**Bắt đầu nhanh** · [Hướng dẫn cài đặt](#6-cài-đặt) · [Chạy pipeline](#7-chạy-toàn-bộ-pipeline) · [Demo 5 phút](docs/demo_guide.md) · [Tìm hiểu dữ liệu qua notebook](notebooks/README.md)

## Mục lục

1. [Bài toán](#1-bài-toán)
2. [Dữ liệu đầu vào](#2-dữ-liệu-đầu-vào)
3. [Kiến trúc hệ thống](#3-kiến-trúc-hệ-thống)
4. [Các tầng dữ liệu](#4-các-tầng-dữ-liệu)
5. [Machine Learning và kết quả thực nghiệm](#5-machine-learning-và-kết-quả-thực-nghiệm)
6. [Cài đặt](#6-cài-đặt)
7. [Chạy toàn bộ pipeline](#7-chạy-toàn-bộ-pipeline)
8. [Chạy notebook đúng thứ tự](#8-chạy-notebook-đúng-thứ-tự)
9. [Dashboard và kết quả](#9-dashboard-và-kết-quả)
10. [Kiểm tra và test](#10-kiểm-tra-và-test)
11. [Lỗi thường gặp](#11-lỗi-thường-gặp)
12. [Tài liệu tham khảo và giới hạn](#12-tài-liệu-tham-khảo-và-giới-hạn)

## 1. Bài toán

### 1.1. Tại sao cần hệ thống này?

Một đơn vị giao hàng có thể lưu hàng nghìn bản ghi nhận và hoàn tất đơn mỗi ngày. Tệp dữ liệu thô cho biết từng sự kiện, nhưng người quản lý cần những thông tin tổng hợp để quyết định nên tập trung vào đâu. Họ cũng cần ước tính thời lượng giao của những đơn chưa hoàn tất, khi kết quả thực tế chưa xuất hiện.

| Câu hỏi nghiệp vụ | Hệ thống giải quyết bằng cách nào? | Kết quả hiện tại |
| :--- | :--- | :--- |
| Dữ liệu có đầy đủ và đáng tin cậy không? | Nạp, chuẩn hóa, kiểm tra khóa, tách bản ghi không hợp lệ, đối soát từng tầng | Đã triển khai pipeline batch |
| Giao hàng mất bao lâu? Vùng nào tập trung nhiều đơn vượt ngưỡng? | Kho dữ liệu đa chiều và KPI trên dashboard | Đã triển khai cho dữ liệu lịch sử |
| Khi vừa nhận đơn, còn bao lâu sẽ giao xong? | Dựng đặc trưng tại thời điểm nhận và huấn luyện mô hình ETA | Có mô hình, sai số còn lớn |
| Sau một lần giao xong, các đơn còn giữ mất bao lâu nữa? | Tái lập giao thức nghiên cứu LaDe (Protocol P) | Có kết quả ngoại tuyến, còn giới hạn leakage |
| Nếu chỉ kiểm tra được một phần đơn đang giao, nên ưu tiên đơn nào? | Xếp hạng nguy cơ theo ETA và so sánh với mốc lịch sử AOI | Có mô phỏng hồi cứu Chongqing; chưa vận hành trực tuyến |

```mermaid
flowchart LR
    A["Dữ liệu giao hàng thô"] --> B["Dữ liệu đã kiểm tra và tổ chức"]
    B --> C["Phân tích quá khứ"]
    B --> D["Nghiên cứu dự đoán ETA"]
    C --> E["Nhận diện vùng và khung giờ cần chú ý"]
    D --> F["Ước tính thời lượng và ưu tiên kiểm tra"]
```

### 1.2. Một tình huống sử dụng

Giả sử người điều phối nhận thấy khu vực A có 80 đơn vượt ngưỡng trong 1.000 đơn, còn khu vực B có 40 đơn vượt ngưỡng trong 200 đơn. Khu vực B có tỷ lệ cao hơn (20% so với 8%), nhưng khu vực A có số đơn vượt ngưỡng lớn hơn. Dashboard giúp người quản lý nhìn cả hai chỉ số để quyết định nơi cần điều tra. Các số này chỉ để minh họa, không phải kết quả thực nghiệm.

Với một đơn mới, mô hình ETA có thể kết hợp khoảng cách tới điểm giao, thời gian nhận, số đơn shipper đang giữ và lịch sử các lần giao đã quan sát. Kết quả là số phút dự kiến còn lại, không phải tuyến đường tối ưu hay thời gian cam kết với khách hàng.

### 1.3. Giá trị cốt lõi

Đóng góp chính của đồ án là quy trình Data Engineering end-to-end có kiểm soát chất lượng, lưu trữ lịch sử, mô hình dữ liệu phân tích và cơ chế công bố kết quả theo lần chạy. Machine Learning khai thác dữ liệu đó để nghiên cứu ETA và hỗ trợ điều phối; không phải mọi kết quả nghiên cứu đều đã được tích hợp thành tính năng sản phẩm trực tuyến.

## 2. Dữ liệu đầu vào

Dataset: [LaDe-D](https://huggingface.co/datasets/Cainiao-AI/LaDe), split giao hàng Yantai. File đã có trong repo: [`data/delivery_yt.csv`](data/delivery_yt.csv).

| Thuộc tính | Giá trị |
| :--- | :--- |
| Số dòng / số cột | 206.431 / 17 |
| Grain (ý nghĩa một dòng) | Một đơn hàng, định danh bằng `order_id` |
| Shipper / region / AOI | 205 / 17 / 8.163 |
| Thời gian nhận đơn | 01/05/2022 – 31/10/2022 |
| Thời gian giao xong muộn nhất | 05/11/2022 |
| SHA-256 | `aa5bca7fdaa8c89d4ab50a2ed2b94fb09f608acc49fc1108a1a612e9c0f5a7ad` |

17 cột được chia thành các nhóm: định danh (`order_id`, `courier_id`), khu vực (`city`, `region_id`, `aoi_id`, `aoi_type`), tọa độ đích (`lng`, `lat`), sự kiện nhận/giao (`accept_time`, `delivery_time`), GPS nhận (`accept_gps_time`, `accept_gps_lng`, `accept_gps_lat`), GPS giao (`delivery_gps_time`, `delivery_gps_lng`, `delivery_gps_lat`) và mã ngày `ds`.

Ví dụ trích một số cột của đơn thật `1004310` từ [báo cáo audit](reports/data/tables/anomaly_examples.csv):

| order_id | courier_id | region_id | accept_time | delivery_time |
| :--- | ---: | ---: | :--- | :--- |
| 1004310 | 4352 | 111 | 06-18 11:44:00 | 06-19 04:47:00 |

Chuỗi thời gian nguồn không có năm; pipeline dùng năm 2022 theo phạm vi dataset. Đơn trên mất 1.023 phút từ khi nhận đến khi hoàn tất. Thời lượng này gồm cả chờ và xử lý các đơn khác, không phải riêng thời gian lái xe. Khoảng cách Haversine là khoảng cách đường chim bay, không phải quãng đường chạy thực tế.

### Khảo sát dữ liệu

![Biểu đồ khảo sát dữ liệu LaDe-D Yantai được lưu trong repository](reports/data/overview.png)

*Hình 1. Biểu đồ từ báo cáo khảo sát dữ liệu thực tế. Xem [báo cáo và các bảng thống kê](reports/data/README.md), [data dictionary](docs/data_dictionary.md) và [chính sách dữ liệu](config/schema.yaml).*

## 3. Kiến trúc hệ thống

```mermaid
flowchart TB
    CSV["CSV LaDe-D: 206.431 đơn"] --> B["Bronze Delta: 17 cột gốc"]
    subgraph Storage["MinIO / Delta Lake — Spark xử lý"]
        B --> S["Silver: 206.062 đơn hợp lệ"]
        B --> R["Rejected: 369 đơn"]
        S --> D["Courier SCD2 + 4 Dimension"]
        S --> F["Gold Fact Delivery"]
        D --> F
        B --> FB["Đặc trưng theo thời điểm nhận"]
        B --> FP["Tập nghiên cứu Protocol P"]
        FB --> ML["Protocol B: LightGBM và khoảng ETA tùy chọn"]
        FP --> MP["Protocol P: tái lập LaDe"]
        B --> SB["Lịch sử sự kiện cho Spark baseline"]
        F --> SB
        SB --> SP["Spark LR / GBT"]
    end
    F --> AGG["Spark tổng hợp KPI"]
    D --> DB[("MySQL Serving")]
    AGG --> DB
    ML --> DB
    MP --> DB
    SP --> AGG
    SP --> DB
    DB --> UI["Streamlit Dashboard"]
    P["Prefect: điều phối, retry, run ID"] -.-> Storage
    P -.-> DB
```

*Hình 2. Luồng dữ liệu thực tế được rút gọn theo mã nguồn. Protocol B và P đọc Bronze; Spark baseline ghép Fact với lịch sử Bronze. Báo cáo nghiên cứu đã lưu cũng được dashboard sử dụng ở các mục đối chiếu.*

| Công nghệ | Lý do sử dụng |
| :--- | :--- |
| MinIO | Object storage tương thích S3 cho dữ liệu nguồn và bảng Delta |
| Delta Lake | Lưu bảng trên Parquet kèm transaction log |
| Apache Spark / PySpark | Đọc, biến đổi, đối soát, tổng hợp dữ liệu và Spark ML |
| Star Schema / SCD2 | Phân tích đa chiều và giữ lịch sử khu vực chính của shipper |
| Prefect | Điều phối các bước, ghi log, retry và kiểm soát trạng thái lần chạy |
| LightGBM / Spark ML | Nghiên cứu, huấn luyện và so sánh mô hình ETA |
| MySQL | Serving các bảng tổng hợp và metric để ứng dụng truy vấn |
| Streamlit | Giao diện tiếng Việt cho người xem kết quả |
| Docker Compose | Đóng gói và khởi động các dịch vụ local |
| Hadoop/Hive/Metabase | Thành phần bổ sung; Hive Metastore, Spark Thrift Server và Metabase không cần cho pipeline chính |

Spark đọc/ghi Delta qua `s3a://`. Pipeline không đăng ký các bảng vào Hive Metastore và không gọi Spark Thrift Server. Chế độ cài đặt nhẹ vẫn thực hiện đầy đủ pipeline.

### 3.1. Luồng incremental V3

```mermaid
flowchart LR
    CSV["CSV Yantai"] --> E["ACCEPTED / DELIVERED theo event time"]
    E --> B["Delta Bronze Events"]
    B --> S["Delta Silver Order State"]
    S --> P["Prediction Log ở mốc điều phối"]
    S --> V["Đối soát sau giao"]
    P --> V
    V --> UI["Streamlit tra cứu vòng đời"]
    P --> UI
```

Prefect tiến mốc replay qua một checkpoint cục bộ. Mỗi checkpoint MinIO gắn với một namespace Delta riêng. Luồng điều phối chỉ phát hành dự đoán cho đơn còn mở đủ điều kiện ở mốc mô phỏng. Đơn nhận và giao xong giữa hai mốc có thể xuất hiện trong tra cứu mà chưa từng có dự đoán được ghi. [Incremental ETL](docs/incremental_etl.md) · [Delivery Operations](docs/delivery_operations.md)

## 4. Các tầng dữ liệu

### 4.1. Input → xử lý → output

| Bước | Input | Xử lý | Output |
| :--- | :--- | :--- | :--- |
| Bronze | CSV 17 cột | Kiểm tra header, khóa; giữ cột nguồn dạng chuỗi | `delivery_bronze`: 206.431 dòng |
| Silver | Bronze | Ép kiểu, timestamp, thời lượng, khoảng cách, cờ chất lượng | `delivery_silver`: 206.062 dòng; `delivery_rejected`: 369 dòng |
| Dimension | Silver | Tách các thực thể, dựng lịch sử SCD2 | 5 bảng dimension |
| Gold Fact | Silver + dimension | Gắn khóa thay thế và kiểm tra toàn vẹn | `fact_delivery_task_gold`: 206.062 dòng |
| ETA B / P | Bronze | Tạo tập đặc trưng và nhãn theo từng giao thức | Các bảng dự đoán và metric ETA |
| Spark baseline | Fact + lịch sử Bronze | Tiền xử lý, LR/GBT, đánh giá | `eta_predictions_gold`, metric |
| Serving | Fact, dimension, dự đoán, metric | Tổng hợp KPI bằng Spark, ghi JDBC | Các bảng MySQL |
| Dashboard | MySQL và CSV benchmark đã lưu | Kiểm tra snapshot, trình bày KPI và kết quả | Giao diện Streamlit |
| Replay V3 | CSV và mốc event time | Tách sự kiện nhận/giao, hợp nhất theo khóa | `bronze_events` theo sự kiện, `silver_order_state` theo đơn |
| Điều phối V3 | Trạng thái đơn, mô hình đã khóa và checkpoint | Giữ dự đoán đầu tiên và đối soát khi quan sát giao | `prediction_log`, `delivery_evaluation`, snapshot tra cứu |

Các số dòng là kết quả tham chiếu đã ghi nhận cho file Yantai có checksum ở mục 2; pipeline kiểm tra lại theo dữ liệu thực sự đọc được, không hard-code số lượng.

### 4.2. Kiểm soát chất lượng

```mermaid
flowchart LR
    B["Bronze: 206.431"] --> Q{"Timestamp hợp lệ và thời lượng dương?"}
    Q -->|Có| S["Silver: 206.062"]
    Q -->|Không| R["Rejected: 369"]
    S --> F["Fact: 206.062"]
```

*Hình 3. Đối soát dữ liệu theo khóa `order_id`.*

Đối với đơn `1004310`, Silver tạo `accept_ts = 2022-06-18 11:44:00`, `delivery_ts = 2022-06-19 04:47:00`, `delivery_minutes = 1023.0`, `day_gap = 1` và `distance_km ≈ 3,364`. Đây là các giá trị có trong báo cáo audit; không phải bản ghi Delta vừa trích xuất.

Các đơn có timestamp không hợp lệ hoặc thời lượng không dương được chuyển sang Rejected kèm lý do. Các bất thường như giao quá 24 giờ hay khoảng cách trên 50 km được gắn cờ, không tự động xóa. Pipeline đọc lại bảng đã ghi và đối soát khóa để phát hiện thiếu hoặc trùng dữ liệu.

### 4.3. Star Schema và SCD2

```mermaid
flowchart TB
    C["dim_courier_silver<br/>courier_sk · SCD2"] --> F["fact_delivery_task_gold<br/>Một dòng / order_id"]
    R["dim_region_gold<br/>region_sk"] --> F
    A["dim_aoi_gold<br/>aoi_sk"] --> F
    D["dim_date_gold<br/>date_key"] -->|Ngày nhận và ngày giao| F
    H["dim_hour_gold<br/>hour_key"] --> F
```

*Hình 4. Fact và năm dimension dùng để phân tích theo shipper, khu vực, AOI và thời gian.*

SCD2 lưu khu vực chính của shipper theo khoảng hiệu lực ngày. Báo cáo [`reports/scd2/evidence.json`](reports/scd2/evidence.json) ghi nhận 226 dòng lịch sử, 3 shipper đổi khu vực chính và 1.977 đơn sẽ bị gán sai phiên bản khu vực nếu chỉ dùng thông tin mới nhất. Đây là lý do sử dụng SCD2; chưa chứng minh SCD2 làm ETA chính xác hơn.

Hiện tại đây là SCD2 dựng lại theo batch, không phải cập nhật tăng dần bằng Delta MERGE. Xem [thiết kế Star Schema](docs/star_schema.md).

## 5. Machine Learning và kết quả thực nghiệm

### 5.1. ETA là gì?

ETA trong đồ án là số phút còn lại từ thời điểm dự đoán đến lúc đơn được giao xong:

```text
Nhãn ETA (phút) = (delivery_ts - query_ts) tính theo phút
Thời điểm giao dự kiến = query_ts + số phút ETA dự đoán
```

Ví dụ giả định: một đơn được nhận lúc 08:00 và giao xong lúc 10:00. Nếu shipper hoàn tất một đơn khác lúc 09:15 thì hai giao thức có nhãn khác nhau:

```mermaid
flowchart LR
    A["08:00<br/>Nhận đơn"] -->|75 phút đã trôi qua| B["09:15<br/>Giao xong một đơn khác"] -->|45 phút còn lại| C["10:00<br/>Đơn hoàn tất"]
    A -->|Protocol B: nhãn 120 phút| C
```

*Hình 5. Protocol B dự đoán tại A; Protocol P dự đoán tại B. Các số phút là nhãn thực tế trong ví dụ, không phải kết quả dự báo.*

| Nhánh | Thời điểm dự đoán | Input của mô hình | Vai trò |
| :--- | :--- | :--- | :--- |
| Protocol B | Lúc nhận đơn | 21 feature ở biến thể mặc định `protocol_b_queue_history` | Hướng đánh giá ETA vận hành |
| Protocol P | Sau một lần giao xong | 8 feature gốc của giao thức LaDe | Tái lập nghiên cứu ngoại tuyến |
| Spark baseline | Lúc nhận đơn | 8 feature số + AOI và region, được mã hóa | Đối chứng LR/GBT trong pipeline |
| ETA interval (tùy chọn) | Lúc nhận đơn | Bộ feature hàng chờ và lịch sử của B | Khoảng 80%, P50 và hạn P90 hiệu chỉnh |

Protocol là cách định nghĩa bài toán, mẫu và cách đánh giá. LightGBM, Linear Regression và Gradient Boosted Trees (GBT) mới là thuật toán. Không so sánh trực tiếp MAE giữa hai giao thức có thời điểm dự đoán hoặc tập chấm khác nhau.

### 5.2. Kiểm soát Data Leakage

Giả sử một shipper đã giao xong hai đơn mất 30 và 50 phút, đang giữ một đơn chưa giao, rồi nhận đơn mới lúc 09:00. Lịch sử thời lượng giao tại 09:00 chỉ được tính từ hai đơn đã hoàn tất: trung bình 40 phút. Không được sử dụng thời điểm giao tương lai của đơn đang giữ hoặc đơn mới để tạo feature.

```mermaid
flowchart LR
    E["Sự kiện Bronze"] --> F["Feature X: thông tin biết tại query_ts"]
    E --> Y["Label y: kết quả sau giao"]
    F --> T["Train: học từ X và y đã khả dụng"]
    Y --> T
    T --> M["Mô hình đã huấn luyện"]
    N["Đơn mới + lịch sử quan sát"] --> I["Feature X mới"] --> M
    M --> O["ETA dự đoán"]
```

*Hình 6. Tách đặc trưng và nhãn; kết quả giao thực tế không được truyền vào mô hình khi dự đoán đơn mới.*

Protocol B mặc định dùng allowlist, lịch sử trước thời điểm nhận, chia tập theo thời gian, kiểm tra nhãn đã xuất hiện trước mốc fit và tính median điền thiếu từ tập train. Có kiểm thử bất biến khi che dữ liệu tương lai. Việc lựa chọn cohort đánh giá còn phụ thuộc khả năng quan sát nhãn và cần tiếp tục kiểm tra. Protocol P gốc có leakage ở `spd`, `ntodo`, `rank` và quy trình dựng quỹ đạo/cửa sổ; bản PIT đã đo độ nhạy một số feature nhưng chưa loại hết các nguồn phụ thuộc tương lai.

Nguồn: [Feature builder](src/eta/features.py), [Dataset builder](src/eta/dataset.py), [Leakage inventory](docs/eta/leak_inventory.md), [Leakage measurement](docs/eta/leak_measurement.md).

### 5.3. Kết quả ETA tại lúc nhận đơn (Yantai)

Benchmark trên 24.647 đơn validation, ba cửa sổ phát triển liên tiếp, trung bình ba seed:

| Cấu hình | MAE (phút, thấp hơn tốt hơn) |
| :--- | ---: |
| B + AOI + GPS dựng từ sự kiện | 109,82 |
| B + hàng chờ và lịch sử gần đây | **104,16** |

ACC@30 của cấu hình hàng chờ là **31,88%**, nghĩa là khoảng 32% dự đoán lệch không quá 30 phút. Mức MAE này chưa đủ để cam kết ETA chính xác với khách hàng. Ba cửa sổ đã được dùng để chọn đặc trưng, chưa phải test độc lập cuối cùng của cấu hình này.

Đối chứng trên cùng 24.647 đơn, cùng bộ feature và seed 42:

| Thuật toán | MAE (phút) |
| :--- | ---: |
| Spark Linear Regression | 129,15 |
| Spark GBT (early stopping) | 127,41 |
| Spark GBT (80 cây, đã hiệu chỉnh) | 126,39 |
| LightGBM | **103,71** |

Đây là benchmark chung, không phải metric mặc định của Spark baseline trong notebook 04. Xem [nguồn dữ liệu và kết quả so sánh](docs/eta/training_data_lineage.md) và [CSV rolling benchmark](reports/eta/eta_accept_benchmark_rolling.csv).

Protocol P đạt MAE khoảng 20,7 phút trên cohort có nhãn từ 1 đến 120 phút theo thiết kế tái lập LaDe. Kết quả đó không đại diện cho ETA vận hành trên mọi đơn; không dùng nó để tuyên bố mô hình chỉ sai 20 phút trong thực tế.

Ba số MAE trong lượt nghiệm thu dùng các tập chấm và cách tổng hợp riêng.

| Kết quả | MAE (phút) | Phạm vi và nơi đọc |
| :--- | ---: | :--- |
| Batch Dashboard | 107,62 | Trung bình ba seed dự báo điểm trên 7.610 đơn của cửa sổ phát triển cuối. Xem **Kết quả Prefect trên CSV lịch sử**. |
| Phase 1 V3 | 94,85 | LightGBM P50 trên 12.504 nhãn hợp lệ trong 12.519 dự đoán của cửa sổ phát triển V3. Khoảng 80% phủ 83,08%. Xem `summary.json` của lượt Phase 1. |
| Operations replay | 140,09 | MAE P50 của 372 đơn có dự đoán đã được đối soát tại mốc cuối. Xem **Điều phối mô phỏng**. |

Thẻ gộp ba cửa sổ trong Dashboard vẫn trình bày benchmark rolling lịch sử. [Báo cáo nghiệm thu V3](docs/v3_acceptance.md)

### 5.4. Mô phỏng hỗ trợ điều phối (Chongqing)

Khi ngân sách theo dõi chỉ cho phép chọn khoảng 20% số đơn đủ điều kiện, mô hình có thể được đánh giá theo khả năng tìm đúng đơn vượt ngưỡng. Mô phỏng dùng ngưỡng minh họa 360 phút kể từ lúc nhận, 111 điểm quyết định trong 37 ngày, 124.329 đơn đủ điều kiện. Mỗi phương pháp chọn cùng 24.910 lượt theo dõi.

| Phương pháp | Đơn vượt ngưỡng được chọn | Precision | Recall |
| :--- | ---: | ---: | ---: |
| Baseline lịch sử AOI | 8.977 | 36,04% | 40,54% |
| ETA P50 | 9.625 | 38,64% | 43,47% |
| ETA P90 hiệu chỉnh cố định | **9.938** | **39,90%** | **44,88%** |

P90 chọn thêm 961 đơn vượt ngưỡng so với AOI, cùng ngân sách theo dõi; precision tăng 3,86 điểm phần trăm (KTC 95%: +3,34 đến +4,39). Precision là tỷ lệ đơn vượt ngưỡng trong danh sách được chọn; recall là tỷ lệ đơn vượt ngưỡng được phát hiện trong tập đủ điều kiện.

Đây là mô phỏng hồi cứu với mô hình được huấn luyện lại trên lịch sử Chongqing, không phải mô hình Yantai áp dụng nguyên trạng, không phải SLA thực tế và chưa chứng minh can thiệp giúp giảm tỷ lệ giao trễ. Replay là thực nghiệm riêng, không được chạy tự động bởi flow Yantai mặc định. Xem [báo cáo và cách tái lập](docs/eta/analysis_limits.md#9-mô-phỏng-điều-phối-theo-ca-trên-chongqing), [CSV kết quả](reports/eta/eta_dispatch_replay_chongqing.csv).

## 6. Cài đặt

### 6.1. Chuẩn bị máy tính

Cần Git, Docker Desktop (Windows/macOS) hoặc Docker Engine có Compose v2 (Linux), Internet cho lần build/tải package đầu tiên và khoảng 10 GB dung lượng trống theo hướng dẫn của repo. Trên Windows, mở PowerShell tại thư mục muốn tải dự án. Khởi động Docker Desktop trước khi chạy lệnh.

- **Chế độ nhẹ (khuyến nghị):** khoảng 4 GB RAM cấp cho Docker theo cấu hình dự án. Có thể cần tăng RAM nếu JVM hết bộ nhớ.
- **Chế độ đầy đủ:** khoảng 6–8 GB RAM cấp cho Docker, có thêm Hive Metastore/Spark Thrift Server tùy chọn.

Kiểm tra công cụ:

```powershell
git --version
docker --version
docker compose version
docker info
```

Nếu đã dùng Docker, không cần cài Java, Spark, Hadoop, MySQL hay Python riêng trên máy để chạy pipeline chính. Các thư viện cần thiết được cung cấp qua container; chế độ đầy đủ có yêu cầu thêm gói nén ở mục 6.4.

### 6.2. Tải repo và tạo cấu hình

```powershell
git clone https://github.com/kOanhNe/Lakehouse-LaDe.git
cd Lakehouse-LaDe
```

Nếu đã clone, thay vì clone lại, cập nhật nhánh chính khi không có thay đổi local xung đột:

```powershell
git switch main
git pull --ff-only origin main
```

Kiểm tra file CSV và checksum trên Windows:

```powershell
Test-Path .\data\delivery_yt.csv
Get-FileHash .\data\delivery_yt.csv -Algorithm SHA256
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

Trên macOS/Linux:

```bash
ls -l data/delivery_yt.csv
shasum -a 256 data/delivery_yt.csv
test -f .env || cp .env.example .env
```

Checksum cần khớp mục 2 để tái lập số liệu Yantai. Nếu đã có `.env` với cấu hình riêng, giữ lại thay vì ghi đè. Các giá trị mặc định trong `.env.example` chỉ dành cho môi trường local. Không commit `.env` hoặc đưa mật khẩu mặc định lên môi trường công khai.

### 6.3. Khởi động chế độ nhẹ (khuyến nghị)

Các tùy chọn tiết kiệm RAM (`local[2]`, driver 1500m, Arrow, 8 shuffle partitions và cấu hình MySQL) đã có trong `docker-compose.yml` của phiên bản được mô tả. Không cần tự sửa file đó.

Tại thư mục gốc repo:

```powershell
# Nếu đã chạy các dịch vụ tùy chọn, dừng để giải phóng RAM
# Bỏ qua lệnh này trên máy mới chưa tạo container
docker compose stop lakehouse metabase dashboard

# Khởi động MinIO và tạo bucket lakehouse
docker compose up -d minio minio-init

# Không kéo thêm Hive/Thrift vào chế độ nhẹ
docker compose up -d --build --no-deps mysql prefect jupyter

# Kiểm tra trạng thái, bao gồm container init đã thoát
docker compose ps -a
```

Đợi MinIO, MySQL và Prefect ở trạng thái healthy, Jupyter ở trạng thái Up; `minio-init` phải kết thúc thành công (Exited 0). Nếu cần, xem `docker compose logs minio-init`. Không sử dụng `docker compose up -d` không kèm service trong chế độ này. Dashboard sẽ được bật sau khi pipeline xong để tiết kiệm RAM.

### 6.4. Khởi động chế độ đầy đủ (tùy chọn)

Chỉ dùng nếu muốn khảo sát Hive/Thrift và có đủ tài nguyên. Đặt ba gói nén đúng tên ở thư mục gốc repo trước khi build `lakehouse`:

- [Hadoop 3.3.6](https://archive.apache.org/dist/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz) — `hadoop-3.3.6.tar.gz`
- [Hive 2.3.10](https://archive.apache.org/dist/hive/hive-2.3.10/apache-hive-2.3.10-bin.tar.gz) — `apache-hive-2.3.10-bin.tar.gz`
- [Spark 3.5.3](https://archive.apache.org/dist/spark/spark-3.5.3/spark-3.5.3-bin-hadoop3.tgz) — `spark-3.5.3-bin-hadoop3.tgz`

```powershell
docker compose up -d --build jupyter dashboard
docker compose ps -a
```

Kiểm tra các service đã sẵn sàng như ở mục 6.3 và `lakehouse` healthy. Metabase có thể bật thêm bằng `docker compose up -d metabase`; không bắt buộc.

### 6.5. Các địa chỉ truy cập

| Dịch vụ | Địa chỉ | Dùng để làm gì? |
| :--- | :--- | :--- |
| Streamlit | http://localhost:8501 | Xem dashboard sau khi pipeline hoàn tất và dashboard đã bật |
| Prefect | http://localhost:4200 | Xem trạng thái, thời gian và log của task |
| JupyterLab | http://localhost:8888 | Mở notebook, xem dữ liệu từng tầng |
| MinIO Console | http://localhost:19001 | Xem bucket và bảng Delta |
| MinIO S3 endpoint | http://localhost:19000 | Kết nối bằng client S3 |
| MySQL | `localhost:3306` | Kết nối database `delivery_source` |
| Metabase (tùy chọn) | http://localhost:3000 | Khám phá dữ liệu MySQL bổ sung |

Thông tin đăng nhập local mặc định: MinIO `minioadmin` / `minioadmin`; MySQL `delivery` / `delivery`. Nếu đã chỉnh `.env`, dùng giá trị tương ứng. Lấy URL Jupyter có token:

```powershell
docker compose exec jupyter jupyter server list
```

## 7. Chạy toàn bộ pipeline

Sau khi các dịch vụ sẵn sàng, chọn **một** trong hai lệnh dưới đây.

### Chạy tiêu chuẩn

```powershell
docker compose exec jupyter python -u -m pipeline.flow
```

### Chạy thêm khoảng ETA (tùy chọn)

```powershell
docker compose exec jupyter python -u -m pipeline.flow --eta-intervals 360
```

Lệnh thứ hai chạy cả pipeline và công bố thêm metric khoảng ETA; 360 là hạn minh họa tính bằng phút từ lúc nhận. Tệp mô hình được lưu ở `reports/eta/models/<run_id>.json`. Không cần chạy lệnh tiêu chuẩn trước.

```mermaid
flowchart TD
    A["1. Bronze"] --> B["2. Silver"] --> C["3. Courier SCD2"]
    C --> D["4. Star dimensions"] --> E["5. Protocol B"]
    E --> F["6. Protocol P"] --> G["7. Fact và Spark baseline"]
    G --> H["8. Serving MySQL"] --> I["COMPLETED"]
```

*Hình 7. Thứ tự tám task trong Prefect. Flow nạp hàm từ các cell có tag `pipeline-step` của notebook.*

Bronze ưu tiên CSV tại `s3a://lakehouse/delivery_yt.csv`; nếu không tồn tại, dùng file `data/delivery_yt.csv` đã mount vào Jupyter. Không cần upload CSV thủ công lên MinIO để chạy lần đầu. Log Bronze ghi đường dẫn nguồn thực tế.

Theo dõi terminal và [Prefect UI](http://localhost:4200). Sau khi flow hoàn tất, bật dashboard (đặc biệt ở chế độ nhẹ):

```powershell
docker compose up -d --build --no-deps dashboard
```

Mở [http://localhost:8501](http://localhost:8501) và bấm làm mới nếu trang đã mở. Kết quả của flow dùng snapshot MySQL cùng `pipeline_run_id`. Trạng thái lỗi hoặc gián đoạn không được hiển thị như một lần chạy thành công.

**Tùy chọn nâng cao:** chạy theo lịch bằng `docker compose exec jupyter python -u -m pipeline.flow --serve --cron "0 2 * * *"`. Tiến trình serve phải được duy trì để tiếp nhận lần chạy theo lịch; không phải dịch vụ scheduler tự tồn tại sau khi tiến trình dừng. Có thể dùng `--train-end YYYY-MM-DD` (mốc Spark baseline) và `--late-threshold MINUTES` (ngưỡng vượt thời lượng của KPI); mặc định ngưỡng KPI là P90 của tập train Spark. Đây là tham số khác với hạn minh họa `--eta-intervals`.

### Mô hình V3 và Operations Replay

Dùng thư mục mới để giữ nguyên kết quả của các lần chạy trước.

```powershell
docker compose exec -T jupyter python -m scripts.experiments.run_eta_v3 --output reports/v3/models
docker compose exec -T jupyter python -m pipeline.delivery_operations_flow --source data/delivery_yt.csv --warehouse reports/v3/replay --models reports/v3/models --until 2022-09-13T10:00:00 --batch-hours 2400 --minio-prefix s3a://lakehouse/v3-operations --verify
```

Sau khi công bố, vào **Điều phối mô phỏng** và tra mã `2707255`. Kịch bản hai mốc và thao tác xem đối soát nằm trong [hướng dẫn demo](docs/demo_guide.md).

## 8. Chạy notebook đúng thứ tự

Không cần chạy từng notebook nếu đã chạy flow. Notebook phục vụ học, giải thích và kiểm tra từng phần.

| Notebook | Mục đích | Đầu vào |
| :--- | :--- | :--- |
| [00 · Data audit](notebooks/00_data_audit.ipynb) | Xem CSV, phân phối, lỗi | CSV |
| [01 · Bronze](notebooks/01_ingest_bronze.ipynb) | Xem dữ liệu thô trong Delta | CSV |
| [02 · Silver](notebooks/02_transform_silver.ipynb) | Xem biến đổi và bản ghi loại | Bronze |
| [03 · Dimension](notebooks/03_dim_courier_silver.ipynb) | Hiểu lịch sử và các bảng chiều | Silver |
| [04 · Fact + Spark baseline](notebooks/04_fact.ipynb) | JOIN fact, tạo feature, LR/GBT | Silver, dimension, Bronze |
| [05 · Serving](notebooks/05_serving.ipynb) | Tính KPI, ghi MySQL | Fact, prediction, dimension |
| [06 · ETA lúc nhận](notebooks/06_eta_accept.ipynb) | Xem feature, tính tay và đối chiếu dự đoán một đơn | CSV khi học; Bronze khi chạy flow |
| [07 · Protocol P](notebooks/07_eta_paper.ipynb) | Tái lập ETA còn lại theo LaDe | Bronze |

Nếu muốn chạy thủ công, làm theo [hướng dẫn notebook](notebooks/README.md); không chạy notebook ghi dữ liệu đồng thời với Prefect. Chạy lại flow để công bố một snapshot đầy đủ sau khi thử nghiệm thủ công. Notebook 06 có ví dụ thực tế đối chiếu dự đoán LightGBM và nạp lại mô hình khoảng ETA cho đơn riêng lẻ.

## 9. Dashboard và kết quả

### 9.1. Đọc dashboard theo câu hỏi nghiệp vụ

| Mục | Người dùng có thể tìm hiểu | Nguồn dữ liệu |
| :--- | :--- | :--- |
| Tổng quan giao hàng | Số đơn, trung vị thời lượng, P90, xu hướng tuần | `agg_overview`, `agg_region_daily` |
| Vùng cần chú ý | Sản lượng, tỷ lệ và số đơn vượt ngưỡng ước tính; chi tiết theo giờ, shipper | `agg_region_summary`, `agg_hourly`, `agg_courier_performance` |
| ETA lúc nhận | MAE, ACC@30/60, kết quả từng cửa sổ, khoảng ETA nếu có | `eta_safe_metrics`, `eta_interval_metrics`, CSV benchmark đã lưu |
| Đối chiếu nghiên cứu | Protocol P, Spark LR/GBT, sai số theo vùng và mẫu dự đoán | `eta_paper_metrics`, `ml_metrics`, `agg_region_error`, `eta_prediction_sample` |
| Điều phối mô phỏng | Danh sách ưu tiên, ETA đã ghi, đối soát sau giao và tra cứu mã đơn | Checkpoint cùng mốc, `dispatch_snapshot.json` và `order_lifecycle.csv` |

Ví dụ sau minh họa bố cục thông tin, **không phải ảnh chụp dashboard thực tế**:

```mermaid
flowchart TB
    H["Tổng quan hiệu suất giao hàng"] --> K["KPI: đơn hàng · trung vị · P90 · tỷ lệ vượt ngưỡng"]
    K --> A["Xu hướng theo tuần"]
    K --> B["Khu vực cần điều tra"]
    B --> C["Chi tiết khung giờ và shipper"]
    K --> D["ETA: MAE · ACC · khoảng dự đoán"]
    D --> E["Đối chiếu mô hình và giới hạn"]
```

*Hình 8. Sơ đồ các nhóm thông tin của dashboard. Mở ứng dụng local để xem giao diện thực tế.*

### 9.2. Kiểm tra MySQL và MinIO

Với mật khẩu local mặc định (đổi tham số nếu đã đổi `.env`):

```powershell
docker compose exec mysql mysql -udelivery -pdelivery delivery_source -e "SHOW TABLES;"
docker compose exec mysql mysql -udelivery -pdelivery delivery_source -e "SELECT * FROM agg_overview;"
docker compose exec mysql mysql -udelivery -pdelivery delivery_source -e "SELECT run_id,status,stage FROM lakehouse_pipeline_runs ORDER BY seq DESC LIMIT 5;"
```

Đối với file Yantai chuẩn, `agg_overview.total_orders` phải khớp 206.062 nếu flow thành công. Mở MinIO Console, chọn bucket `lakehouse`, thư mục `warehouse/` để xem các bảng Delta có `_delta_log` và file Parquet.

Dashboard kiểm tra trạng thái lần chạy trước và sau khi đọc bảng. Chỉ lần mới nhất `COMPLETED` với tất cả bảng bắt buộc cùng mã run mới được hiển thị; bảng khoảng ETA tùy chọn cũng phải khớp mã. Delta và MySQL hiện ghi đè từng bảng, nên truy vấn trực tiếp trong lúc flow chạy vẫn có thể thấy dữ liệu ghi dở.

## 10. Kiểm tra và test

Chạy kiểm tra trong Jupyter container sau khi các dịch vụ sẵn sàng; không chạy integration đồng thời với flow vận hành.

```powershell
docker compose exec -T jupyter python -m scripts.checks.validate_schema
docker compose exec -T jupyter python -m pytest -m "not integration" -q -p no:cacheprovider
docker compose exec -T jupyter python -m pytest -m integration -q -p no:cacheprovider
```

Integration test dùng namespace và bảng thử riêng, cần Spark/Delta, MinIO, MySQL và Prefect API. Các bài test kiểm tra đối soát khóa, SCD2, dữ liệu tương lai, trạng thái snapshot, lỗi khi ghi serving và phục hồi lần chạy.

Để chạy các bài kiểm tra không cần hạ tầng, bên ngoài Docker trên Windows (Python 3.12):

```powershell
py -3.12 -m venv .venv
.venv\Scripts\python.exe -m pip install -e .
.venv\Scripts\python.exe -m scripts.checks.validate_schema
.venv\Scripts\python.exe -m pytest -m "not integration" -q
```

Một số unit test Spark cần PySpark và JVM nên có thể bị skip nếu môi trường local thiếu chúng. Dùng container để kiểm tra đầy đủ các test Spark.

Tái lập Protocol P và phân tích độ nhạy nhãn ngoài Docker:

```powershell
.venv\Scripts\python.exe -m scripts.experiments.run_paper_protocol --source data/delivery_yt.csv
.venv\Scripts\python.exe -m scripts.experiments.run_label_sensitivity
```

Kết quả kiểm thử đã ghi nhận theo từng đợt, điều kiện môi trường và các giới hạn nằm tại [docs/implementation_status.md](docs/implementation_status.md). Không coi kết quả lịch sử là bằng chứng test vừa chạy trên một checkout mới.

## 11. Lỗi thường gặp

| Hiện tượng | Cách kiểm tra / xử lý |
| :--- | :--- |
| Docker không kết nối được | Mở Docker Desktop, kiểm tra `docker info` |
| Jupyter yêu cầu token | `docker compose exec jupyter jupyter server list` |
| Bucket `lakehouse` chưa tồn tại / `NoSuchBucket` | `docker compose up -d minio minio-init`, xem log init |
| `PATH_NOT_FOUND` khi đọc Delta | Kiểm tra bước upstream; chạy lại flow đầy đủ |
| `JAVA_GATEWAY_EXITED`, `Py4JNetworkError` | Xem log, kiểm tra RAM; dừng service tùy chọn và dashboard, tăng RAM nếu cần; khởi động lại Jupyter rồi chạy flow |
| `pandas dtypes must be int, float or bool: aoi` | Kiểm tra image cũ; build lại Jupyter bằng `docker compose up -d --build --no-deps jupyter` (chế độ nhẹ, dịch vụ phụ thuộc đã sẵn sàng) |
| `WindowExec No Partition Defined` | Cảnh báo hiệu năng Spark; kiểm tra tiến độ task và log |
| Dashboard trống / dữ liệu không đồng nhất | Kiểm tra Prefect và `lakehouse_pipeline_runs`; chạy lại flow, mở dashboard khi `COMPLETED` |
| Snapshot điều phối đang dở hoặc đã cũ | Chạy lại mốc replay và công bố qua `pipeline.delivery_operations_flow` với cùng checkpoint và mô hình |
| Không mở được cổng local | Kiểm tra `docker compose ps`, xem log và xung đột cổng |

Lệnh xem log:

```powershell
docker compose ps -a
docker compose logs --tail=100 jupyter prefect mysql minio dashboard
```

Nếu pipeline thất bại, đọc log theo mã lần chạy, xử lý nguyên nhân rồi chạy lại toàn bộ flow. Pipeline dùng batch overwrite, không tiếp tục từ checkpoint giữa các bảng.

Dừng hệ thống nhưng giữ volume dữ liệu:

```powershell
docker compose down
```

> **Cảnh báo:** Chỉ khi muốn xóa dữ liệu local trong các Docker volume (MinIO, MySQL và volume khác) mới dùng `docker compose down -v`. Lệnh này không xóa CSV trong repo nhưng có thể xóa các bảng đã xử lý; cần tạo lại bucket và chạy lại pipeline.

## 12. Tài liệu tham khảo và giới hạn

### Cấu trúc repository

```text
Lakehouse-LaDe/
├── config/          # Schema và cấu hình thí nghiệm
├── data/            # CSV Yantai
├── docker/          # Dockerfile, cấu hình Hadoop/Hive, JAR
├── docs/            # Kiến trúc, dữ liệu, leakage và kết quả ETA
├── notebooks/       # Các bước audit, ETL, serving và ML
├── pipeline/        # Prefect flow và trạng thái run
├── dashboard/       # Streamlit, truy vấn snapshot và insight
├── reports/         # Kết quả audit, SCD2 và thí nghiệm ETA
├── scripts/         # Kiểm tra và chạy thí nghiệm riêng
├── src/             # Module lakehouse và ETA dùng chung
├── tests/           # Unit test và integration test
├── docker-compose.yml
└── README.md
```

### Phạm vi và giới hạn hiện tại

| Đã triển khai / có kết quả | Chưa chứng minh hoặc chưa triển khai đầy đủ |
| :--- | :--- |
| ETL batch, kiểm soát chất lượng, Star Schema, SCD2 | Incremental SCD2, CDC, benchmark quy mô lớn |
| Replay CSV tăng dần, Delta MERGE và mô phỏng điều phối theo mốc | Live ingestion, nhiều writer, dự đoán trên mọi lần nhận |
| Dashboard lịch sử, snapshot theo run ID | Công bố nguyên tử đồng thời toàn bộ bảng, vận hành doanh nghiệp |
| ETA ngoại tuyến, hàm dự đoán đơn riêng từ mô hình khoảng đã lưu | API inference online, tiếp nhận sự kiện mới liên tục, model drift monitoring |
| So sánh mô hình, audit leakage, nghiên cứu khoảng ETA | Loại bỏ toàn bộ leakage Protocol P, test độc lập cuối cấu hình B mặc định |
| Replay điều phối trên Chongqing (huấn luyện lại) | Pilot thật, chứng minh giảm giao trễ hoặc chuyển nguyên mô hình sang thành phố khác |

Pipeline chính dùng dữ liệu Yantai năm 2022. Protocol B và P chuyển Bronze sang pandas trên driver; chưa chứng minh huấn luyện phân tán cho dữ liệu rất lớn. Ngưỡng vượt thời lượng của dashboard là ngưỡng theo dõi, không phải cam kết SLA doanh nghiệp. Hệ thống không tối ưu tuyến đường, không tự phân công shipper và không đưa ra cam kết ETA với khách.

### Đọc thêm

- [LaDe research repository](https://github.com/wenhaomin/LaDe) và [dataset LaDe](https://huggingface.co/datasets/Cainiao-AI/LaDe)
- [Data audit](docs/00_data_audit.md), [data dictionary](docs/data_dictionary.md), [schema](config/schema.yaml)
- [Star Schema](docs/star_schema.md), [SCD2 evidence](reports/scd2/evidence.json)
- [Notebook walkthrough](notebooks/README.md), [Prefect pipeline](pipeline/README.md)
- [Training data lineage](docs/eta/training_data_lineage.md), [Leakage audit](docs/eta/leak_inventory.md), [Analysis and limitations](docs/eta/analysis_limits.md)
- [Implementation status and test evidence](docs/implementation_status.md)
- [Lakehouse-LaDe V3](docs/v3.md) · [Nghiệm thu cuối](docs/v3_acceptance.md) · [Hướng dẫn demo](docs/demo_guide.md)

---

*Phạm vi tài liệu là Lakehouse-LaDe V3. Phiên bản source đã chạy và các kết quả từng đợt có trong báo cáo nghiệm thu cuối.*
