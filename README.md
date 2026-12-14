# Xây dựng Data Lakehouse cho vận hành giao hàng chặng cuối tại thành phố Yên Đài (Yantai)

Tiểu luận chuyên ngành Kỹ thuật dữ liệu tại HCMUTE. Dự án xử lý dữ liệu giao hàng LaDe-D của Yên Đài, kiểm tra từng mã đơn từ CSV đến bảng sự kiện và công bố các chỉ số vận hành trên Streamlit. Thử nghiệm dự đoán thời lượng minh họa cách khai thác dữ liệu tại thời điểm nhận đơn.

[Phiên bản TLCN](https://github.com/kOanhNe/Lakehouse-LaDe/tree/main) · [Mã đầy đủ cho KLTN](https://github.com/kOanhNe/Lakehouse-LaDe/tree/kltn) · [Mốc nghiệm thu cũ v3.1.0](https://github.com/kOanhNe/Lakehouse-LaDe/tree/v3.1.0)

## Lý do lựa chọn bài toán

Một đơn nhận hôm qua và giao hôm nay góp vào hai chỉ số ở hai ngày khác nhau. Nếu chỉ nhóm theo ngày nhận, báo cáo sẽ bỏ sót lượng đơn chuyển ngày khi tính số đơn hoàn tất. Tương tự, gán vùng hiện tại của shipper cho mọi đơn cũ có thể làm sai số liệu từng vùng dù tổng toàn thành phố vẫn đúng. Lakehouse giữ lại các mốc và khóa cần thiết để kiểm tra những sai lệch này.

## Mục tiêu

- Bảo toàn dữ liệu gốc, tách đơn thiếu điều kiện tính thời lượng và truy vết lý do.
- Thiết kế Fact một dòng mỗi đơn cùng năm bảng chiều và lịch sử vùng chính của shipper.
- Đối chiếu chỉ số với từng đơn và chỉ hiển thị các bảng MySQL thuộc cùng lượt hoàn tất.
- Minh họa dữ liệu có thể biết ở thời điểm nhận bằng dự báo ngoại tuyến và phát lại vòng đời một đơn.

## Câu hỏi nghiệp vụ

| Câu hỏi | Cách kiểm tra |
|---|---|
| Mỗi ngày nhận, giao và còn chờ bao nhiêu đơn? | Tách ngày nhận và ngày giao, kiểm tra số dư đầu và cuối ngày |
| Thời lượng phân bố thế nào? | Đọc biểu đồ, trung vị, P90 và đơn giao qua ngày |
| Vùng nào có nhiều đơn vượt ngưỡng nhất? | Đếm trực tiếp theo vùng của đơn |
| Vùng nào có tỷ lệ cao nhất? | Chia số vượt ngưỡng cho tổng đơn dương trong vùng |
| Giờ nhận nào cần rà soát? | Đối chiếu cả số lượng và tỷ lệ trong từng vùng |
| Đơn trên 24 giờ ảnh hưởng thế nào? | So sánh trên cùng vùng trước và sau khi tách nhóm |
| Dùng vùng mới nhất thay vùng lịch sử sai ở đâu? | Nối Fact với phiên bản SCD2 hiệu lực vào ngày nhận rồi so với phiên bản hiện tại |

## Phạm vi và giới hạn

[LaDe-D Yantai](https://huggingface.co/datasets/Cainiao-AI/LaDe-D) có 17 cột, nhận đơn từ tháng 5 đến hết tháng 10/2022 và có bản ghi giao sang tháng 11. Các mốc được đọc theo giờ Yên Đài. Đây là phân tích hồi cứu trên một máy. Số dư chỉ bao gồm đơn có hai mốc hợp lệ và thời lượng dương.

Dữ liệu thiếu giờ hẹn của khách hàng, sự kiện hủy, lịch ca, thời tiết, tuyến thực tế và nhật ký quét. Ngưỡng theo dõi giúp chọn nhóm hồ sơ cần rà soát. Không có căn cứ đánh giá vi phạm SLA hay quy nguyên nhân cho cá nhân, ca làm hoặc điều phối.

## Kiến trúc hệ thống

~~~mermaid
flowchart TB
    CSV["CSV LaDe-D Yantai"] --> B
    subgraph D["Delta Lake trên MinIO"]
        B["Bronze · 17 cột chuỗi"] --> S["Silver · đơn có thời lượng dương"]
        B --> R["Rejected · lý do loại"]
        S --> C["Courier SCD2"]
        S --> M["Vùng · AOI · Ngày · Giờ"]
        S --> F["Gold Fact · một đơn mỗi dòng"]
        C --> F
        M --> F
        E["Dự báo và chỉ số Protocol B"]
        G["Dự báo Spark và thông tin lượt chạy"]
    end
    B --> PB["Protocol B · Spark đọc Bronze, pandas và LightGBM"]
    PB --> E
    B --> SP["Spark MLlib"]
    F --> SP
    SP --> G
    F --> AG["Spark · tổng hợp nghiệp vụ"]
    C --> AG
    M --> AG
    AG --> SQL["MySQL Serving"]
    C --> SQL
    M --> SQL
    PB --> SQL
    SP --> SQL
    SQL --> UI["Streamlit và Plotly"]
    CSV --> OFF["Ngoại tuyến · pandas, NumPy và LightGBM"]
    OFF --> TAB["Bảng 4.8 · notebook 06"]
    CSV --> RE["Replay riêng · nhận và giao"]
    RE --> DS["Delta sự kiện và trạng thái đơn"]
    P["Prefect · 7 tác vụ batch"] -.-> B
    P -.-> AG
~~~

Các bảng Delta phục vụ xử lý và đối soát. MySQL chứa bảng tổng hợp, bảng chiều, thông tin lượt chạy và mẫu dự báo. Kết quả Bảng 4.8 và replay có đường chạy riêng. [Chi tiết sáu quan hệ Fact–Dimension](docs/star_schema.md) · [Từ điển dữ liệu](docs/data_dictionary.md)

## Công nghệ và lý do sử dụng

| Công nghệ | Vai trò thực tế |
|---|---|
| Docker Compose | Khởi động dịch vụ, tách mạng và volume theo dự án |
| Spark và PySpark | Chuyển kiểu, kiểm tra khóa, nối theo thời gian, tổng hợp và huấn luyện baseline Spark |
| MinIO và Delta Lake | MinIO lưu đối tượng qua S3A, Delta quản lý phiên bản bảng và MERGE trong replay |
| Prefect | Theo dõi thứ tự tác vụ, lần thử lại và mã lượt chạy |
| MySQL | Phục vụ truy vấn gọn qua JDBC và lưu trạng thái công bố |
| Streamlit và Plotly | Tra ngày, vùng, giờ nhận, nhóm shipper và các chỉ số minh họa |
| Jupyter, pandas, NumPy, LightGBM | Kiểm tra theo tầng và tái lập ba phương pháp tại lúc nhận |

## Luồng xử lý dữ liệu

1. **Bronze** đọc CSV, kiểm tra 17 cột và tính duy nhất của mã đơn.
2. **Silver** chuyển kiểu, tính thời lượng và gắn cờ. Rejected lưu mã đơn và lý do. Đơn trên 24 giờ hay thiếu GPS vẫn có thể đủ điều kiện thời lượng.
3. **Courier SCD2** chọn vùng có nhiều đơn nhất mỗi shipper mỗi ngày. Khi hòa, chọn mã vùng nhỏ hơn.
4. **Star Dimensions** dựng chiều vùng, AOI, ngày và giờ. Chiều ngày được dùng cho cả nhận và giao.
5. **Protocol B** minh họa ETA lúc nhận từ Bronze, tối đa 12 đơn có thời lượng dương mỗi shipper mỗi ngày.
6. **Gold Fact và Spark baseline** nối đúng phiên bản shipper, kiểm tra sáu khóa, huấn luyện LR và GBT.
7. **MySQL Serving** ghi, đọc lại và đối chiếu các bảng tổng hợp và bảng chiều. Các tác vụ mô hình ghi chỉ số của mình ở bước 5 và 6.

MySQL công bố từng bảng. [Dashboard](dashboard/serving.py) kiểm tra trạng thái và mã lượt chạy trước và sau khi đọc. Khi đang chạy hoặc gặp lỗi, dashboard tạm ẩn số liệu. [Chi tiết pipeline và cách chạy lại](pipeline/README.md)

## Kết quả thực nghiệm

### Đối soát và phân tích

| Phép đo | Kết quả trên Yên Đài |
|---|---|
| Nguồn → Silver / Rejected → Fact | 206.431 → 206.062 / 369 dòng bằng 0 → 206.062 |
| Giao khác ngày nhận / trên 24 giờ | 2.987 / 2.650 đơn. Có 337 đơn qua ngày nhưng tối đa 24 giờ |
| Trung vị / P90 toàn kỳ | 208 / 497 phút |
| Ngưỡng theo dõi | P90 xấp xỉ trên tập fit Spark trước 01/10 là 485 phút. Đếm được 22.222 đơn **lớn hơn** ngưỡng |
| Ngày 13/09/2022 | 12 chờ đầu ngày + 971 nhận − 965 giao = 18 chờ cuối ngày |
| Vùng theo số lượng / theo tỷ lệ | Vùng 111 có 2.858 đơn vượt. Vùng 146 có 2.253/2.710 đơn vượt, tương ứng 83,14% |
| Giờ nhận | Từ 08 giờ đến trước 11 giờ có 17.303/133.189 đơn vượt. Riêng khung 10 giờ có 6.406/64.230 đơn vượt |
| Vùng 146 | Tách 1.826 đơn trên 24 giờ làm trung vị giảm từ 2.119 xuống 458,5 phút và mất 67,38% số đơn của vùng |
| SCD2 | 203 shipper, 226 phiên bản, 23 lần đổi vùng. Dùng vùng mới nhất làm thay đổi phân loại lịch sử của 1.981 đơn |

Tỷ lệ vượt của nhóm 06 giờ cao hơn nhóm 10 giờ ở vùng 115 nhưng thấp hơn ở vùng 111. Cần tra lịch ca và ngày cụ thể trước khi đề xuất điều chỉnh. [Kịch bản đối chiếu](docs/demo_guide.md)

### Bảng 4.8 · Dự đoán thời lượng từ nhận đến giao

| Phương pháp trên cùng 12.504 đơn | MAE (phút) | ACC@30 |
|---|---:|---:|
| Trung vị vùng và khung 4 giờ | 136,67 | 16,26% |
| Hồi quy tuyến tính NumPy, 21 đặc trưng | 117,08 | 18,24% |
| LightGBM P50, 21 đặc trưng | 94,85 | 32,56% |

Thử nghiệm đọc CSV bằng pandas, huấn luyện trên 133.147 đơn trước 30/08, chọn điểm dừng với 8.802 đơn từ 30/08 đến 05/09 và hiệu chỉnh khoảng với 8.656 đơn từ 06 đến 12/09. Từ 13 đến 24/09/2022, dự đoán 12.519 lượt nhận rồi ghép 12.504 nhãn dương theo mã đơn. Đây là cửa sổ phát triển đã được xem khi thiết kế.

P50 là trung vị dự đoán. Protocol P ở nhánh KLTN dùng thời điểm sau một lượt giao. Protocol B trên dashboard chọn mẫu dựa trên nhãn dương, có 7.610 đơn mỗi seed và MAE trung bình 107,62 phút. Spark LR trong MySQL dùng tám biến số, hai biến phân loại và chấm trên 36.625 đơn từ 01/10. Các tập chấm này khác nhau nên không xếp hạng chung. [Cách tính và kiểm tra rò rỉ dữ liệu](docs/eta/training_data_lineage.md)

## Cài đặt và chạy

Dùng Docker Desktop với Linux containers, WSL2, Git và Python 3.11 trở lên. Lần đầu cần mạng để tải image, gói Python và thư viện Spark. Chạy PowerShell tại thư mục chứa `docker-compose.yml`. Tệp `.env` cục bộ chứa thông tin đăng nhập cho các volume đã khởi tạo. Giữ tệp đó khi chạy lại.

~~~powershell
git clone https://github.com/kOanhNe/Lakehouse-LaDe.git
Set-Location Lakehouse-LaDe
if (-not (Test-Path .env)) { python scripts/init_env.py }
Get-FileHash data/delivery_yt.csv -Algorithm SHA256
docker compose config --quiet
docker compose up -d --build --wait
docker compose ps -a
docker compose exec -T jupyter python -m pipeline.flow
~~~

Đối chiếu SHA-256 với [cấu hình nguồn](config/prereg.yaml). Compose mặc định dùng tên `lade-tlcn`. Nếu chạy nhiều phiên bản, chọn tên riêng bằng biến `COMPOSE_PROJECT_NAME` và bảo đảm các cổng không trùng. MinIO Init kết thúc với mã 0 sau khi tạo bucket. Chờ Prefect báo Completed rồi mở dashboard.

| Dịch vụ | Địa chỉ cục bộ |
|---|---|
| Streamlit | [127.0.0.1:8501](http://127.0.0.1:8501) |
| Prefect | [127.0.0.1:4200](http://127.0.0.1:4200) |
| MinIO Console | [127.0.0.1:19001](http://127.0.0.1:19001), API ở cổng 19000 |
| Jupyter | [127.0.0.1:8888](http://127.0.0.1:8888), lấy URL đăng nhập bằng `docker compose exec jupyter jupyter server list` |
| MySQL | 127.0.0.1 cổng 3306, cơ sở dữ liệu `delivery_source` |

### Tái lập Bảng 4.8 và phép đếm nghiệp vụ

Chọn thư mục đầu ra mới mỗi lần huấn luyện. Lệnh cuối dùng ngưỡng của lần chạy mặc định đã đối chiếu trong `pipeline_run_info`.

~~~powershell
docker compose exec -T jupyter python -m scripts.experiments.run_eta_v3 --output reports/tlcn-runs/p50
docker compose exec -T jupyter python -m scripts.checks.doi_chieu_lr --models reports/tlcn-runs/p50 --output reports/tlcn-runs/table48.json
docker compose exec -T jupyter python -m scripts.checks.doi_soat_nghiep_vu --threshold 485 --output reports/tlcn-runs/business.json
~~~

## Kịch bản demo

Mở 7 tác vụ trên Prefect, kiểm tra thư mục Delta trong MinIO, rồi đối soát ngày 13/09 trên Streamlit. Chuyển sang vùng 111 và 146, kiểm tra giờ nhận trong vùng 115, giải thích SCD2 và mở notebook 06. Kết thúc bằng [replay đơn 1213589](docs/incremental_etl.md). [Các bước và câu hỏi phản biện](docs/demo_guide.md)

## Kiểm thử

Chạy sau khi batch hoàn tất. Kiểm thử tích hợp dùng vùng dữ liệu riêng và chủ động mô phỏng lỗi để kiểm tra khôi phục. Hai lần đối soát kiểm tra cả phiên bản Delta và nội dung MySQL.

~~~powershell
docker compose exec -T jupyter python -m scripts.checks.validate_schema
docker compose exec -T jupyter python -m scripts.checks.check_project
docker compose exec -T jupyter python -m pytest -m "not integration" -q
docker compose exec -T jupyter python -m pytest -m integration -q
docker compose exec -T jupyter python -m scripts.checks.verify_batch --output reports/tlcn-runs/before.json
docker compose exec -T jupyter python -m pipeline.flow
docker compose exec -T jupyter python -m scripts.checks.verify_batch --previous reports/tlcn-runs/before.json --output reports/tlcn-runs/after.json
docker compose exec -T jupyter python -m scripts.checks.run_notebooks --output reports/tlcn-runs/notebooks
~~~

[Kết quả nghiệm thu TLCN](docs/TLCN_ACCEPTANCE.md) · [Điều kiện chạy notebook](notebooks/README.md) · [Đồng bộ báo cáo Word và bằng chứng](docs/TLCN_REPORT_SYNC.md). Dùng `docker compose stop` khi kết thúc demo để giữ nguyên volume.

## Hướng phát triển KLTN

Nhánh [kltn](https://github.com/kOanhNe/Lakehouse-LaDe/tree/kltn) bảo toàn bản đầy đủ có Protocol P, Delivery Operations, mô phỏng điều phối và thực nghiệm Chongqing. Hướng nghiên cứu tiếp theo là tính 21 đặc trưng đúng thời điểm bằng Spark, lưu trên Delta, so sánh batch với luồng sự kiện và đánh giá trên dữ liệu độc lập có nhật ký vận hành.
