# Xây dựng Data Lakehouse cho vận hành giao hàng chặng cuối tại thành phố Yên Đài (Yantai)

**Tiểu luận chuyên ngành · Kỹ thuật dữ liệu**

Trần Thị Thanh Trang và Lê Huỳnh Kiều Oanh

**Giảng viên hướng dẫn** TS. Phan Thị Thể

Mã nguồn chính thức nằm trên nhánh `main` của [Lakehouse-LaDe](https://github.com/kOanhNe/Lakehouse-LaDe). Thư mục làm việc trên máy demo là `D:\Lakehouse-LaDe-TLCN`.

<a id="mo"></a>
## Mở hệ thống trong PowerShell

### A. Máy bảo vệ đã có dữ liệu

Mở Docker Desktop, đợi Docker Engine chạy. Giữ nguyên `.env`, thư mục và volume đã dùng để công bố. Chạy trong PowerShell trên máy bảo vệ, trước khi chia sẻ màn hình.

~~~powershell
Set-Location D:\Lakehouse-LaDe-TLCN
docker compose --profile tools up -d minio dashboard lab prefect
docker compose ps -a
docker compose exec lab jupyter server list
~~~

Đợi MinIO `healthy`, `init` thoát mã 0 và ba dịch vụ giao diện chạy. Mở [Dashboard](http://127.0.0.1:18511) → **Chất lượng**. Khi đã thấy `COMPLETED`, mã lượt và số dòng đúng, có thể demo ngay. Compose gọi `init` theo quan hệ phụ thuộc. Bước này tạo hoặc kiểm tra bucket và quyền đọc. Lệnh trên không gọi `batch` và không huấn luyện. Dùng token vừa lấy ở [JupyterLab](http://127.0.0.1:18888/lab), đăng nhập [MinIO](http://127.0.0.1:19001) bằng `VIEW_USER` và `VIEW_PASSWORD` trong `.env`. Xem lịch sử ở [Prefect](http://127.0.0.1:14200). Giữ kín token, mật khẩu và terminal.

### B. Máy mới hoặc kho chưa công bố lần nào

Theo [cài đặt từ đầu](#cai). Cần CSV trong gói, Docker, Python và Internet. Chạy bootstrap, build, khởi tạo, sau đó chạy batch một lần. Mã sẽ tạo các bảng, huấn luyện và lưu mô hình từ CSV. Không cần image riêng, mô hình huấn luyện sẵn, MySQL, kết quả V2 hay KLTN.

### C. Chủ động chạy lại toàn bộ và huấn luyện lại

Sau khi mở như A và kiểm tra API như [bước 3](#server), dùng lệnh batch ở [bước 4](#batch) **một lần**. Lượt mới sẽ thay con trỏ phục vụ khi công bố thành công. Chờ hoàn tất rồi tải lại trang và khởi động lại kernel. Nếu chỉ thiếu lịch sử Prefect, xem [cách kiểm tra flow](#prefect) trước. Khi gặp lỗi, dừng ở bước đang làm và tra [bảng xử lý](#loi).

## Mục lục

- [Mở lại, cài mới hoặc huấn luyện lại](#mo) · [Bài toán](#bai) · [Kiến trúc](#kt) · [Công nghệ](#cn) · [Mã nguồn](#ma)
- [Môi trường](#mt) · [Cài từ đầu](#cai) · [Dịch vụ](#dv) · [Dashboard](#ui) · [24 bảng](#dl) · [ETA và kết quả](#ml)
- [Prefect](#prefect) · [MinIO](#minio) · [JupyterLab](#lab) · [Kiểm thử và tái lập](#test) · [Demo 12 phút](#demo) · [Xử lý lỗi](#loi) · [Dừng và mở lại](#dung) · [Giới hạn](#gh)

<a id="bai"></a>
## Bài toán và kết quả

Ngày 13/09/2022, nhân viên nhận 971 đơn và hoàn tất 965 đơn. Có 12 đơn tồn từ hôm trước nên cuối ngày còn **18 đơn**, dù lượng việc chỉ tăng 6. Người điều phối cần kiểm số dư, người phân tích cần tìm vùng có nhiều đơn kéo dài, còn người kiểm tra cần tra lại từng mã tạo nên chỉ số. Hệ thống lưu hai ngày sự kiện, lịch sử vùng và phiên bản các bảng để trả lời ba câu hỏi này.

Từ 206.431 đơn LaDe-D Yên Đài, hệ thống giữ 206.062 đơn có thời lượng dương, tách 369 đơn bằng 0 và đối soát số dư trong 189 ngày. Phần dự đoán thử ước lượng **số phút từ khi nhận đến khi giao** ngay lúc nhận. Trên kỳ lịch sử F3, MAE giảm từ 136,67 phút ở mốc trung vị xuống 94,85 phút ở cấu hình được chọn. Chỉ 32,56% kết quả lệch tối đa 30 phút. Xem [giới hạn sử dụng](#gh).

<a id="kt"></a>
## Kiến trúc và luồng thực thi

~~~mermaid
flowchart TD
  CSV["LaDe-D + SHA-256"] --> B["Bronze"]
  B --> S["Silver"]
  B --> R["Rejected"]
  S --> D["5 chiều và Fact"]
  D --> G["10 bảng Gold"]
  B --> T["replay - mốc nhận và giao"]
  B --> E["Trạng thái tại lúc nhận và huấn luyện F3"]
  E --> M["state, predictions, metrics, importance và tệp mô hình"]
  B --> V["Kiểm tra dữ liệu trên MinIO"]
  R --> V
  S --> V
  D --> V
  G --> V
  T --> V
  M --> V
  V --> P["Manifest COMPLETED và đổi latest"]
  P --> A["Reader chốt phiên bản và đọc bằng delta-rs"]
  A --> U["Streamlit và JupyterLab"]
~~~

**Điều phối.** Prefect gọi lần lượt `bronze → silver → star → aggregates → timeline → training → validate → publish`. Mũi tên trong hình biểu thị nguồn dữ liệu. Huấn luyện lấy lại 17 trường Bronze, dựng lịch sử trước lúc nhận rồi mới ghép nhãn để chấm. Bảng `replay` lưu mốc sự kiện để kiểm tra.

**Công bố.** Mỗi lần ghi có `attempt_id` riêng. Sau khi kiểm khóa, số dòng, mô hình và tập bảng, hệ thống ghi danh mục của `run_id` rồi cập nhật con trỏ. Delta quản lý giao dịch từng bảng. Việc đọc 24 bảng cùng phiên dựa vào danh mục của ứng dụng. Reader đối chiếu mã băm, trạng thái và phiên bản trước khi đọc, tránh ghép các thư mục có thời gian sửa mới nhất. Xem [quy trình](pipeline/README.md).

Xem bản hình của [kiến trúc](docs/figures/architecture.svg), [lược đồ sao](docs/figures/star-schema.svg), [luồng công bố](docs/figures/publication.svg) và [pipeline ETA](docs/figures/eta.svg). Các bảng đối chiếu được lưu cùng mã nguồn. [Kết quả thực nghiệm](docs/results/README.md)

<a id="cn"></a>
## Công nghệ

Đối chiếu [Dockerfile](Dockerfile), [Compose](docker-compose.yml), [khóa Python](requirements.lock), [khóa Prefect](requirements-prefect.lock) và [JAR](config/jars.json).

| Thành phần | Phiên bản | Vai trò và lý do chọn |
|---|---|---|
| Python | 3.11 trong image | Dùng chung thư viện xử lý, kiểm thử và mô hình |
| PySpark | 3.5.3, local[2] | Cửa sổ lịch sử, ghép khóa và tổng hợp theo cùng lược đồ |
| Delta Spark | 3.3.2 | Ghi dữ liệu có nhật ký, định danh và phiên bản riêng từng bảng |
| MinIO / mc | 2025-09-07 / 2025-02-04 | Kho S3 cục bộ, tách quyền ghi và quyền trình bày |
| deltalake | 0.22.3 | Đọc Delta bằng delta-rs ở giao diện mà không cần mở Spark |
| Prefect | 3.6.6 | Theo dõi thứ tự, trạng thái và nhật ký từng tác vụ |
| scikit-learn | 1.7.2 | So sánh hồi quy tuyến tính và rừng ngẫu nhiên |
| LightGBM | 4.7.0 | Cây tăng cường cho cả mục tiêu bình phương và phân vị |
| Streamlit | 1.52.2 | Tra đơn, đối chiếu chỉ số và gọi mô hình đã lưu |
| JupyterLab | 4.5.1 | Cho phép kiểm tra từng bước bằng notebook |

<a id="ma"></a>
## Cấu trúc mã nguồn

~~~text
.
├── README.md, .env.example, docker-compose.yml, Dockerfile
├── requirements.txt, requirements.lock, requirements-prefect.lock, pyproject.toml
├── config/       schema.yaml, eta.yaml, regression.json, source.sha256, jars.json
├── data/         delivery_yt.csv và giấy phép dữ liệu
├── docker/       viewer.json quy định quyền đọc
├── src/          lakehouse/ và eta/
├── pipeline/     điều phối, xác minh và công bố
├── dashboard/    ứng dụng và bộ đọc Delta
├── notebooks/    hai notebook trình diễn
├── scripts/      bootstrap, đối chứng, thí nghiệm và checks/
├── tests/        ca kiểm thử, cấu hình tại pytest.ini
├── docs/         từ điển, sơ đồ, kết quả, triển khai và tái lập
└── reports/      hướng dẫn đọc hồ sơ
~~~

- [Spark và ETL](src/lakehouse/etl.py), [quy tắc dùng chung và SCD2](src/lakehouse/common.py), [đầu vào](src/lakehouse/delivery_data.py), [Gold](src/lakehouse/gold.py), [lược đồ sao](docs/star_schema.md).
- [Điều phối](pipeline/publish.py), [kiểm chất lượng](pipeline/checks.py), [đối chiếu từ CSV](pipeline/verify.py), [ghi danh mục](pipeline/publication.py).
- [Tập ứng viên](src/eta/dataset.py), [đặc trưng](src/eta/features.py), [huấn luyện](src/eta/experiment.py), [mô hình lưu](src/eta/artifacts.py), [khoảng dự đoán](src/eta/intervals.py).
- [Điểm vào](dashboard/app.py), [giao diện](dashboard/v3.py), [chỉ số](dashboard/insights.py), [đọc Delta](dashboard/delta_reader.py), [suy luận](dashboard/eta_delta.py), [kiểm thử](tests/).

<a id="mt"></a>
## Môi trường

Máy kiểm tra dùng Windows, PowerShell, Docker Desktop chạy Linux containers, Docker Engine 29.9.2 và Compose 5.6.1. Docker thấy 8 CPU logic và khoảng 6,74 GiB RAM. Spark chạy hai luồng cục bộ, driver đặt 1.900 MiB. **Khuyến nghị để chuẩn bị** máy 16 GB RAM, cấp Docker khoảng 8 GB, 4 CPU logic và dự trù 20 GB trống cho image, bộ nhớ đệm, dữ liệu và nhiều lần chạy. Đây là dự trù, chưa đo cấu hình tối thiểu.

Dùng Python 3.11 trên máy chủ cho bootstrap, không cần venv hay Java cài riêng. Cần mạng để tải image, thư viện Python và JAR. Để trống các cổng TCP 18511, 19001, 18888 và 14200 trên loopback. Cấu hình mặc định nằm trong [.env.example](.env.example). Các lệnh dưới đây dùng PowerShell ở **thư mục chứa docker-compose.yml** trừ phần A. Chạy từng dòng và dừng nếu có lỗi.

<a id="cai"></a>
## Cài đặt từ đầu trên Windows

### 1. Kiểm tra mã và dữ liệu

Nếu lấy từ GitHub trên máy mới, mở PowerShell tại thư mục cha muốn lưu dự án.

~~~powershell
git clone --branch main https://github.com/kOanhNe/Lakehouse-LaDe.git Lakehouse-LaDe-TLCN
Set-Location .\Lakehouse-LaDe-TLCN
~~~

Giải nén gói mã nguồn đã nhận hoặc mở bản Git TLCN. Mở PowerShell ngay tại thư mục chứa README này. Bật Docker Desktop. Nếu không thấy phiên bản máy chủ, chờ Docker chạy Linux containers. Nếu Windows mở Microsoft Store, lệnh `python` đang trỏ tới bí danh. Trên máy bảo vệ đã có uv, thay **từ đầu lệnh** `python` bằng `uv run --no-project --python 3.11 python` ở tất cả các lệnh chạy trên máy chủ. Ví dụ, `uv run --no-project --python 3.11 python scripts/bootstrap.py` đã được kiểm tra. Trên máy mới chưa có Python hoặc uv, cài Python 3.11 và thêm vào PATH trước khi mở lại PowerShell. Giữ nguyên lệnh Docker.

~~~powershell
Get-Item .\docker-compose.yml, .\scripts\bootstrap.py, .\data\delivery_yt.csv
python --version
docker version
docker compose version
Get-FileHash .\data\delivery_yt.csv -Algorithm SHA256
Get-Content .\config\source.sha256
~~~

Hai mã phải giống nhau, bỏ qua hoa thường. Mã đăng ký là `aa5bca7fdaa8c89d4ab50a2ed2b94fb09f608acc49fc1108a1a612e9c0f5a7ad`. Nếu khác, lấy lại [CSV gốc trong gói](data/delivery_yt.csv), tránh mở rồi lưu lại bằng Excel. Dữ liệu LaDe-D do Cainiao-AI công bố trên [trang LaDe-D](https://huggingface.co/datasets/Cainiao-AI/LaDe-D) theo [Apache 2.0](data/LICENSE.txt). Giấy phép này áp dụng cho dữ liệu.

### 2. Tạo cấu hình và kiểm thư viện

Sau khi khớp CSV, chạy từ gốc có quyền ghi và truy cập Internet.

~~~powershell
python scripts/bootstrap.py
docker compose config -q
~~~

[Bootstrap](scripts/bootstrap.py) tạo `.env` với bốn giá trị ngẫu nhiên nếu chưa có, chuẩn bị `.runtime`, `artifacts` và 5 JAR trong `.deps` rồi kiểm SHA-256. Đợi `CSV and JAR checks passed` và lệnh cấu hình thoát 0. Bootstrap giữ `.env` có sẵn. Nếu file hiện tại chứa khóa trống, khôi phục file đúng của máy trước. Không sao chép nguyên mẫu trống, không cần `debug-logs/v3.env` và không chia sẻ `.env`.

<a id="server"></a>
### 3. Build, khởi tạo MinIO và mở giao diện

Chỉ build sau khi bước 2 thành công. Đây là bước chuẩn bị máy mới, có thể mất nhiều phút.

~~~powershell
docker compose up -d --build
docker compose --profile tools up -d lab prefect
docker compose ps -a
Invoke-RestMethod http://127.0.0.1:14200/api/health
~~~

Lệnh đầu dựng image dùng chung, chạy MinIO, `init` và Dashboard. `init` tạo bucket và gắn quyền xem sau khi MinIO sẵn sàng. Lệnh thứ hai bật công cụ. Đợi `healthy`, `init` thoát 0 và API trả `True`. Nếu API chưa sẵn sàng, đợi rồi thử lại dòng cuối. Nếu `init` lỗi, xem log theo [mục vận hành](#dung). Kho mới chưa có chỉ số để hiển thị.

<a id="batch"></a>
### 4. Chạy một lượt đầy đủ có lưu lịch sử

Chỉ chạy khi các điều kiện bước 3 đã đạt và chưa có batch khác. Giữ PowerShell mở đến khi kết thúc.

~~~powershell
docker compose run --rm --no-deps -e PREFECT_API_URL=http://prefect:4200/api batch
~~~

Tìm `PUBLISHED`, trạng thái flow `Completed` và mã thoát 0. `--rm` chỉ xóa container của lượt đã kết thúc. Trên [Dashboard](http://127.0.0.1:18511), mở **Chất lượng** để so `run_id` với danh mục trong `artifacts/<run_id>` và kiểm 206.431 = 206.062 + 369. Mở **Mô hình** để kiểm 12.504 nhãn. Nếu lỗi, tra task đầu tiên thất bại trước khi chạy lại. Giữ nguyên dữ liệu cũ.

<a id="dv"></a>
## Dịch vụ và cổng mặc định

| Service | Chức năng và URL | Máy → container | Đăng nhập | Dùng để kiểm | Trạng thái |
|---|---|---|---|---|---|
| `minio` | [Console](http://127.0.0.1:19001) | 19001 → 9001 | Cặp VIEW trong `.env` | Bucket, bảng và manifest | healthy |
| `minio` | API S3 nội bộ | không mở → 9000 | Ứng dụng dùng quyền theo vai trò | Đọc và ghi object | cùng container |
| `init` | Chuẩn bị kho, không có web | — | Tự lấy cấu hình | Bucket và chính sách | Exited (0) |
| `dashboard` | [Streamlit](http://127.0.0.1:18511) | 18511 → 8501 | Mở trực tiếp | Sáu trang phân tích | Running |
| `lab` | [JupyterLab](http://127.0.0.1:18888/lab) | 18888 → 8888 | Token phiên | Hai notebook | Running khi bật tools |
| `prefect` | [Prefect UI](http://127.0.0.1:14200) | 14200 → 4200 | Mở trực tiếp trên máy | Flow, task và log | Running khi bật tools |
| `batch` | Xử lý và huấn luyện | — | Tự lấy cấu hình | Lệnh ở bước 4 | Kết thúc sau khi chạy |

Nếu đã tùy chỉnh `MINIO_PORT`, `UI_PORT`, `LAB_PORT` hoặc `PREFECT_PORT` trong `.env`, thay cổng máy trong URL tương ứng. Đừng dùng cổng API S3 để đăng nhập Console.

<a id="ui"></a>
## Sử dụng Dashboard

Chọn **Chức năng** ở đầu trang. Xem mã lượt hiển thị trước khi đối chiếu. Dùng các ví dụ dưới đây với CSV đã đăng ký.

| Trang | Thao tác | Nguồn và kết quả cần đọc |
|---|---|---|
| Tổng quan | Chọn ngày quan sát 13/09/2022 | `agg_overview`, `agg_daily_balance`. Kiểm 12 + 971 − 965 = 18. Đọc số dư theo ngày, tránh cộng các số tồn |
| Phân tích | Chọn **Vùng giao**, so 111 và 146. Sang **Giờ nhận**, chọn toàn thành phố hoặc vùng. Xem **Trên 24 giờ**, rồi **Nhân viên** | Gold theo vùng, giờ, độ nhạy và SCD2. So chiều cao cột theo đúng đơn vị. Vùng 111 có nhiều đơn vượt ngưỡng nhất, tỷ lệ cao nhất thuộc vùng 146. Có 2.650 đơn dài hơn 24 giờ |
| Chất lượng | Đọc Prefect, Run, Attempt và SHA-256. Kiểm số dòng, lý do loại | Manifest, Rejected và kết quả kiểm tra. 369 dòng bằng 0. Thiếu GPS vẫn có thể có thời lượng hợp lệ |
| Truy vết | Chọn **Từ mã đơn**, nhập `4128020`, nhấn Enter. Chọn nhóm `agg_region_daily`. Thử chiều ngược **Từ vùng và ngày nhận** → 86 → 16/09/2022 | Bronze → Silver → Fact và các chiều → Gold. Đơn này kéo dài 558 phút. Nhóm có 107 đơn, 7 vượt 485 phút. Gold lưu tổng, danh sách thành viên lấy từ Fact |
| Mô hình | Mở **Phiên bản mô hình và cửa sổ thời gian**, chọn **Xem chi tiết** để đổi cấu hình | `metrics`, `importance` và manifest. So MAE, RMSE cùng đơn vị phút, ACC theo phần trăm. Độ quan trọng không chứng minh quan hệ nhân quả |
| Dự đoán | Nhập `4128020`, giữ cấu hình thắng, bấm **Chạy dự đoán**, sau đó bật **Hiện thời lượng thực và sai số** | Trạng thái lúc nhận, mô hình và `predictions`. Ở lượt minh họa, dự báo khoảng 141,09 phút so với 558 phút. Đây là ví dụ sai số lớn. Mã ngoài F3 có thể không có trạng thái |

<a id="dl"></a>
## Dữ liệu và 24 bảng Delta

[CSV có 17 trường](docs/data_dictionary.md) gồm mã đơn, vùng, thành phố, nhân viên, tọa độ đích, AOI và loại, thời gian nhận, GPS nhận kèm thời điểm, thời gian giao, GPS giao kèm thời điểm và `ds`. Giữ `order_id` dạng chuỗi. Khóa trống hoặc trùng làm dừng xử lý. Ghép năm 2022 theo `Asia/Shanghai`. Dùng sự kiện nhận và giao để tạo khóa ngày. Có 2.422 dòng thiếu từng tọa độ GPS nhận. Gắn cờ, giữ đơn qua ngày và đơn dài nếu thời lượng vẫn dương.

| Bảng | Đơn vị mỗi dòng và khóa | Vai trò |
|---|---|---|
| `bronze` | Một `order_id` | 206.431 dòng gốc và thông tin nguồn |
| `silver` | Một `order_id` đủ điều kiện | 206.062 dòng có hai mốc hợp lệ và số phút dương |
| `rejected` | Một `order_id` bị loại | 369 dòng có lý do. Hợp với Silver phải khôi phục đúng tập khóa Bronze |
| `fact` | Một `order_id` Silver | Thời lượng và sáu khóa ngoại, gồm `accept_date_key` và `delivery_date_key` cùng trỏ đến chiều ngày |
| `dim_region` | Một vùng, `region_sk` | `region_id`, tâm `centroid_lat/lng`, hộp bao `min_lat/lng`, `max_lat/lng`, số AOI quan sát `distinct_aoi_observed`. Chỉ các tọa độ đích hợp lệ đóng góp thống kê địa lý |
| `dim_aoi` | Một AOI, `aoi_sk` | `aoi_id`, `aoi_type`, tâm quan sát. Nếu một AOI có nhiều loại thì dừng. Fact nối vùng riêng vì một AOI có thể xuất hiện ở nhiều vùng |
| `dim_courier` | Một phiên bản vùng của một nhân viên, `courier_sk` | `courier_id`, `region_id`, `effective_date`, `end_date`, `is_active`. Nối cùng người khi ngày nhận nằm trong [ngày hiệu lực, ngày kết thúc) |
| `dim_date` | Một ngày liên tục trong toàn khoảng nhận và giao, `date_key` dạng số YYYYMMDD | `full_date`, `year`, `month`, `day`, `week_of_year`, `day_of_week` (thứ Hai = 1), `day_name`, `is_weekend`. Fact nối hai lần qua `accept_date_key` và `delivery_date_key` |
| `dim_hour` | Một giờ nguyên, `hour_key` 0–23 | Fact nối bằng `accept_hour_key`. `part_of_day` chia Sáng 6–10, Trưa 11–13, Chiều 14–17, Tối 18–21, Đêm 22–5 |
| `agg_overview` | Toàn bộ Fact | Số đơn, nhân viên, vùng, trung bình, trung vị, P90, số và tỷ lệ vượt ngưỡng, tỷ lệ trên 24 giờ |
| `agg_region_daily` | `region_id`, `order_date` | Số đơn, nhân viên hoạt động, khoảng cách trung bình, thời lượng trung bình và trung vị, số và tỷ lệ vượt |
| `agg_hourly` | `accept_hour` nguyên | Số đơn, thời lượng trung bình và trung vị, số và tỷ lệ vượt |
| `agg_region_summary` | `region_id` của đơn | Số đơn và nhân viên, thời lượng trung bình, trung vị, P90, vượt mốc, `over_24h`, `over_24h_rate`, `median_up_to_24h` |
| `agg_courier_performance` | `courier_id` | Số đơn, khoảng cách trung bình, thời lượng trung bình, trung vị, tối đa, vượt mốc, `late_threshold_min`, `main_region_id` là vùng nhiều đơn nhất toàn kỳ, hòa chọn mã nhỏ |
| `agg_region_hourly` | `region_id`, `accept_hour` nguyên | Số đơn, trung vị thời lượng, số và tỷ lệ vượt |
| `agg_daily_balance` | `date_key`, `full_date` | `opening` đầu ngày, `accepted` nhận, `delivered` giao và `closing` cuối ngày. Ngày trống nhận hoặc giao có số phát sinh tương ứng bằng 0 |
| `agg_duration` | `bucket` từ 1 đến 8 | Số đơn theo các khoảng phút mở trái, đóng phải với biên 0, 60, 120, 240, 360, 480, 720, 1.440 và +∞ |
| `agg_scd2` | Toàn bộ Fact | `couriers`, `versions`, `reassigned`, `order_vs_history` và `total_orders` |
| `agg_sensitivity` | `cohort` bằng `all` hoặc `up_to_24h` | Số đơn, `mean_min`, `median_min`, `p90_min`, số vượt mốc và số qua ngày. Hai tập có chồng lấn, không cộng với nhau |
| `replay` | Một `order_id` Bronze | Hai mốc sự kiện để đối chiếu lịch sử |
| `state` | Một ứng viên F3 tại lúc nhận | 21 biến cho 12.519 lượt nhận |
| `predictions` | Kỳ, lần thực nghiệm, seed, cấu hình và đơn | Dự báo, nhãn khi có và điều kiện chấm |
| `metrics` | Kỳ, lần thực nghiệm, seed và cấu hình | Sai số và tài nguyên sử dụng |
| `importance` | Cấu hình và đặc trưng của lượt | Mức quan trọng theo mô hình |

**SCD Type 2.** Với mỗi người và ngày nhận, chọn vùng có số đơn lớn nhất, hòa thì chọn mã nhỏ hơn. Mở phiên bản khi vùng đổi. Nối theo ngày hiệu lực. 203 nhân viên tạo 226 phiên bản. Nếu áp phiên bản cuối cho quá khứ, 1.981 đơn đổi nhóm. Vùng trội này suy ra từ đơn cả ngày, không dùng làm biến dự đoán lúc nhận hoặc bằng chứng điều chuyển nhân sự.

**Hai ngày và ngưỡng.** Cuối ngày D đếm đơn nhận đến D nhưng giao sau D. Có 2.987 đơn giao khác ngày, trong đó 337 đơn kéo dài tối đa 24 giờ. Mốc rà soát cố định là **trên 485 phút**, có 22.222 đơn. Mốc này xuất phát từ P90 xấp xỉ Spark với sai số hạng 0,01 trên 169.412 đơn có cả hai mốc trước 01/10. P90 nội suy tuyến tính trên cùng tập là 497 phút. Xem [quy tắc kiểm dữ liệu](docs/00_data_audit.md).

<a id="ml"></a>
## Dự đoán thời lượng giao

Mục tiêu bằng `(delivery_ts − accept_ts)` tính theo phút. Tại **t** là lúc nhận, chỉ lấy sự kiện lịch sử trước t. **D** trong bảng sau là các đơn có thời lượng dương đã hoàn tất trước t. Cửa sổ k ngày lấy từ t − k ngày đến trước t. Giả định đã biết đích giao. Loại tọa độ nhận ghi sau t khỏi phép tính. Giá trị thiếu được thay bằng trung vị học từ tập huấn luyện.

<details>
<summary>21 đặc trưng theo thứ tự của mô hình</summary>

| Vị trí | Tên biến theo `config/eta.yaml` | Đơn vị, cách tạo |
|---:|---|---|
| 1 | `pending_order_count` | Số lượt nhận của người giao trước t trừ số lượt đã đóng trước t. Đơn 0 phút vẫn đóng hàng chờ |
| 2 | `completed_order_count` | Số đơn D cùng nhân viên |
| 3 | `courier_avg_min` | Trung bình số phút của D cùng nhân viên |
| 4 | `distance_to_last_delivery_km` | Km giữa điểm đích hiện tại và điểm đích của đơn D gần nhất cùng nhân viên. Hòa giờ giao thì sắp mã đơn dạng chuỗi để lấy dòng cuối |
| 5 | `candidate_lat` | Vĩ độ điểm đến của đơn, độ |
| 6 | `candidate_lng` | Kinh độ điểm đến của đơn, độ |
| 7 | `candidate_aoi_type` | Mã loại AOI của đơn |
| 8 | `candidate_region_id` | Mã vùng của đơn. Không dùng vùng trội SCD2 tính cả ngày |
| 9 | `accept_hour` | Giờ nhận cộng phút chia 60. Khác với giờ nguyên của Gold |
| 10 | `aoi_past_avg_min` | Số phút trung bình của D tại cùng AOI |
| 11 | `aoi_past_count` | Số đơn D tại cùng AOI |
| 12 | `accept_to_stop_km` | Km từ GPS nhận đến đích. Cần hai cặp tọa độ hợp lệ và mốc ghi GPS không muộn hơn t |
| 13 | `courier_accepted_today` | Số lượt nhận của cùng nhân viên từ đầu ngày đến trước t |
| 14 | `courier_delivered_today` | Số đơn D cùng nhân viên giao từ đầu ngày đến trước t |
| 15 | `courier_idle_min` | Phút từ lần giao D gần nhất của người giao đến t. Có thể đang xử lý tác vụ khác |
| 16 | `aoi_recent_count` | Số đơn D cùng AOI trong 28 ngày |
| 17 | `aoi_recent_avg_min` | Số phút trung bình của D cùng AOI trong 28 ngày |
| 18 | `region_hour_recent_count` | Số đơn D cùng vùng và cùng giờ nhận nguyên trong 28 ngày |
| 19 | `region_hour_recent_avg_min` | Số phút trung bình của nhóm ở vị trí 18 |
| 20 | `courier_recent_avg_min` | Số phút trung bình của D cùng nhân viên trong 7 ngày |
| 21 | `courier_recent_gap_avg_min` | Khoảng cách thời gian trung bình giữa hai lần giao D kế tiếp trong cùng ngày giao của nhân viên, tính theo lần giao sau trong 7 ngày. Bỏ khoảng trống đầu ngày |

</details>

**Thiết kế F3, seed 42.** Học trên 133.147 đơn hoàn tất trước 30/08/2022. Dùng 8.802 đơn từ 30/08 đến 05/09 để xác thực, 8.656 đơn từ 06 đến 12/09 để hiệu chỉnh khoảng. Kỳ đánh giá từ 13 đến 24/09 có 12.519 lượt nhận, chấm chung 12.504 nhãn dương. Cấu hình có MAE xác thực thấp nhất thắng, hòa thì ưu tiên ACC@30 cao hơn rồi tên cấu hình. MAE xác thực của phương án thắng là 86,46 phút. Xem [tham số khóa](config/eta.yaml).

| Phương pháp | MAE (phút) | RMSE (phút) | MedAE (phút) | ACC@30 (%) | ACC@60 (%) |
|---|---:|---:|---:|---:|---:|
| Historical Median | 136,67 | 315,16 | 93,50 | 16,26 | 32,73 |
| Linear Regression | 117,08 | 279,69 | 81,85 | 18,24 | 37,01 |
| Random Forest | 100,65 | 263,79 | 62,80 | 24,68 | 48,07 |
| LightGBM L2 | 97,84 | **261,68** | 59,34 | 25,83 | 50,64 |
| LightGBM P50 gốc | 95,07 | 272,03 | 49,31 | 32,52 | 57,62 |
| LightGBM sau sắp phân vị | **94,85** | 271,47 | **49,26** | **32,56** | **57,68** |

Trung vị lịch sử theo vùng và khung bốn giờ dùng trung vị chung khi nhóm dưới 30 mẫu học. Ba thuật toán dùng cùng 21 biến. Hai dòng cuối là biến thể LightGBM. Khi sắp P10, P50, P90 sau chặn âm, dự đoán điểm là giá trị giữa. MAE và MedAE là trung bình và trung vị sai số tuyệt đối. RMSE nhấn mạnh sai số lớn. ACC@30 và ACC@60 đếm tỷ lệ lệch tối đa 30 và 60 phút. LightGBM L2 tốt hơn về RMSE ở đây. Khi gộp 53.730 nhãn F1–F4 theo từng đơn, MAE của phương án sắp phân vị là 91,36 phút.

**Tải lại.** Dashboard kiểm SHA-256 của tệp mô hình trong manifest rồi tính lại trên `state`. Chọn đúng mã đơn và cấu hình để so với `predictions`. Không cần huấn luyện khi xem một đơn. Xem [quy trình ML](docs/ml.md) và [lệnh tái lập](#test).

<a id="prefect"></a>
## Prefect

Mở [API health](http://127.0.0.1:14200/api/health) rồi [giao diện](http://127.0.0.1:14200). Trong **Flows** chọn **LaDe-TLCN**, mở lượt theo `prefect_run_id` ở trang Chất lượng. Xem đồ thị tám tác vụ và **Logs**. Nếu thất bại, tìm tác vụ đầu tiên ở trạng thái Failed, kiểm tra ngoại lệ đầu tiên và thời điểm trước khi đọc lỗi phụ thuộc.

Lệnh [bước 4](#batch) chuyển log về server ở `http://prefect:4200/api` trong mạng Compose. Lệnh `docker compose run --rm --no-deps batch` dùng Prefect tạm trong container. Chỉ chọn một trong hai cách. Bật server sau này không nhập lại lượt tạm. Kiểm bộ lọc ngày và volume Prefect trước khi kết luận lịch sử bị mất.

<a id="minio"></a>
## MinIO

Mở [Console](http://127.0.0.1:19001). Mở riêng `.env` bằng trình soạn thảo, lấy **giá trị** bên phải dấu bằng của `VIEW_USER` và `VIEW_PASSWORD` cho hai ô đăng nhập. Cặp `STORE_USER`, `STORE_PASSWORD` dành cho quản trị cục bộ và tiến trình ghi. Tài khoản trình diễn có [quyền đọc](docker/viewer.json).

Trong Object Browser chọn `yantai-tlcn`. Lần theo đường dẫn sau, thay phần trong ngoặc nhọn bằng giá trị thực.

1. `_manifest/latest.json` cho `run_id` và mã băm danh mục. Mở `_manifest/runs/<run_id>.json`, kiểm `COMPLETED`, `checks.passed`, 24 bảng và `attempt_id`.
2. `snapshots/<attempt_id>/fact/_delta_log/` lưu nhật ký giao dịch. So UUID, version, số dòng và tệp với manifest. Hai lượt đều có thể có version 0 ở hai đường dẫn riêng.
3. `models/<attempt_id>/` chứa mô hình. `raw/<sha256>/delivery_yt.csv` lưu nguồn theo nội dung. Tài khoản VIEW chỉ được tải object thuộc các nhánh danh mục, snapshot và mô hình. Không chỉnh con trỏ, sửa JSON hay xóa tệp Parquet thủ công.

<a id="lab"></a>
## JupyterLab

Khi `lab` chạy, dùng dòng cuối ở [phần A](#mo) để lấy token sau `token=`. Dán riêng token vào [trang đăng nhập](http://127.0.0.1:18888/lab). Cổng 8888 trong container được ánh xạ thành 18888. Thư mục gốc trên giao diện chính là `/work/notebooks` gắn chỉ đọc.

1. Mở [01_van_hanh.ipynb](notebooks/01_van_hanh.ipynb) → **Run → Run All Cells**. Đọc ID lượt, chất lượng, số dư, vùng và độ nhạy với đơn dài.
2. Mở [02_truy_vet.ipynb](notebooks/02_truy_vet.ipynb), chạy từ đầu. Theo mã đơn qua Fact tới nhóm Gold rồi đối chiếu tập chấm mô hình. Khi thay mã trong ô, chạy lại từ ô đó.
3. Sau khi công bố lượt mới, khởi động lại kernel và chạy từ đầu để đổi danh mục. Nếu thấy trống, kiểm đúng cổng và thư mục `notebooks` trên máy.

<a id="test"></a>
## Kiểm thử và tái lập

### Kiểm tra trong lúc chuẩn bị demo

Ở gốc dự án đã build và có lượt công bố hợp lệ, nhập mã **Run** trên trang Chất lượng khi được hỏi. Lệnh thứ nhất sau khi nhập kiểm SHA-256 manifest, nguồn và mã. Lệnh tiếp theo đọc các bảng bằng tài khoản viewer và thử ghi một khóa ngẫu nhiên. Chỉ chạy phép thử quyền trên cấu hình viewer chuẩn. Thành công khi bị từ chối ghi và in `READ ONLY`. Nếu danh mục sai, giữ nguyên kho, kiểm lại mã lượt và phiên bản mã.

~~~powershell
$runId = Read-Host "Run ID"
python scripts/checks/verify_release.py "artifacts/$runId/manifest.json"
Get-Content -Raw -Encoding UTF8 scripts/checks/reader_access.py | docker compose exec -T dashboard python -
~~~

Trên máy có đủ bộ nhớ, trước buổi trình bày, chọn **một** trong các lệnh dưới hoặc chạy riêng từng nhóm. Các dòng lần lượt kiểm tra ML, Spark, hợp đồng dữ liệu và công bố, giao diện, cuối cùng là **toàn bộ** gồm tích hợp với snapshot thật. Cần `dashboard`, MinIO và cấu hình đã kiểm. Mỗi dòng phải trả mã 0. Nếu có `skipped`, đọc lý do riêng. Nếu lỗi, đọc tên test và ngoại lệ đầu tiên. Không thay giá trị mong đợi để bỏ qua lỗi.

~~~powershell
docker compose run --rm --no-deps --entrypoint python batch -m pytest -p no:cacheprovider -q tests/test_ml_eta.py
docker compose run --rm --no-deps --entrypoint python batch -m pytest -p no:cacheprovider -q tests/test_lakehouse_steps.py
docker compose run --rm --no-deps --entrypoint python batch -m pytest -p no:cacheprovider -q tests/test_minio_contract.py tests/test_publication.py
docker compose run --rm --no-deps --entrypoint python batch -m pytest -p no:cacheprovider -q tests/test_ui.py
docker compose run --rm --no-deps -e TLCN_UI_LIVE=1 --entrypoint python batch -m pytest -p no:cacheprovider -q -s --tb=short
~~~

### Thực nghiệm tách riêng

Dùng máy thử hoặc dự án Compose cô lập có CSV đã khớp và **lượt công bố riêng**. Sau khi build, ở thư mục gốc, chạy từng dòng, đợi xong mới chạy dòng kế. Không đo khi máy đang học mô hình. Tên mới tránh ghi đè kết quả. Đầu ra `/artifacts` trong container tương ứng `artifacts` trên máy. Nếu bất kỳ lệnh nào lỗi, giữ đầu ra để kiểm tra và dùng mã mới khi thử lại.

~~~powershell
$id = [guid]::NewGuid().ToString("N")
docker compose run --rm --no-deps --entrypoint python batch -m scripts.bench_semantics --csv /input/delivery_yt.csv --out "/artifacts/semantic-$id"
docker compose run --rm --no-deps --entrypoint python batch -m scripts.bench_spark --csv /input/delivery_yt.csv --out "/artifacts/spark-$id"
docker compose run --rm --no-deps --entrypoint python batch -m scripts.bench_serving --csv /input/delivery_yt.csv --out "/artifacts/serving-$id"
~~~

Kiểm `summary.json` trong từng thư mục con và các bảng đối chứng SCD2, ngày và ngưỡng. Với hai phép đo thời gian, đọc `summary.csv` và `timings.csv`, so kết quả theo khóa trước khi diễn giải tốc độ. Trong phép đo lịch sử 5 lượt sau làm nóng, pandas nhanh hơn ở 6/6 công đoạn trên một máy. Với 5 truy vấn, trung vị đọc và tính từ Gold khoảng 31–36 ms, thấp hơn đọc lại Delta Fact khoảng 1.411–1.416 ms. CSV ở đĩa cục bộ, Delta qua MinIO. Kết quả phụ thuộc bộ nhớ đệm và tải máy.

Để tái lập bốn kỳ và đối chứng nhóm biến, dùng cùng môi trường thử, dành thời gian riêng cho huấn luyện. Chạy dòng kiểm tra sau khi dòng học hoàn tất.

~~~powershell
$out = "/artifacts/eta-" + [guid]::NewGuid().ToString("N")
docker compose run --rm --no-deps --entrypoint python batch -m scripts.ml_run --source /input/delivery_yt.csv --output $out --ablate
docker compose run --rm --no-deps --entrypoint python batch -m scripts.ml_verify --source /input/delivery_yt.csv --output $out
~~~

Đối chiếu `metrics.csv` và `predictions.csv` trong F1–F4, q4 và q6. So cùng mã đơn, điều kiện chấm và seed. `ml_verify` tính lại từ dự báo và nguồn. Các lệnh đo và học là quy trình tái lập, thời gian trên máy khác có thể đổi. [Hướng dẫn kiểm chứng](docs/reproducibility.md) có các phép thử gián đoạn và phục hồi. **Chỉ thử lỗi, đổi con trỏ hoặc rollback trên kho thử riêng**.

<a id="demo"></a>
## Kịch bản demo 12 phút

Chuẩn bị sẵn bốn tab đã đăng nhập, đóng cửa sổ chứa bí mật. Không build hoặc chạy batch khi đang trình bày.

| Phút | Mở và thao tác | Điều cần chỉ ra |
|---|---|---|
| 0–1 | Tổng quan, chọn 13/09/2022 | Vì sao chênh 6 nhưng còn 18 đơn cần bàn giao |
| 1–2 | Sơ đồ README, lần theo Bronze → Fact → Gold | Hai nhánh kiểm dữ liệu và học từ lịch sử nhận |
| 2–3 | MinIO → yantai-tlcn → _manifest → latest.json, mở danh mục tương ứng | Một lượt có 24 bảng. Theo attempt đến thư mục Fact |
| 3–4 | Prefect → Flows → LaDe-TLCN, chọn đúng ID | Tám tác vụ, mở Logs của validate và publish |
| 4–5 | Chất lượng → so mã lượt và số dòng | 206.062 + 369 khớp 206.431 |
| 5–6 | Truy vết → nhập 4128020, mở hai khối dữ liệu và chọn agg_region_daily | 558 phút, vùng 86, 16/09, thuộc 7 trong 107 đơn vượt ngưỡng |
| 6–7 | Tổng quan → 13/09, đối chiếu notebook 01 | Đầu kỳ 12, nhận 971, giao 965, còn 18. Hai sự kiện dùng hai khóa |
| 7–8 | Phân tích → Nhân viên, mở notebook 02 để tra vùng | 203 người, 226 phiên bản suy ra từ đơn |
| 8–10 | Mô hình → đổi Xem chi tiết giữa rừng ngẫu nhiên và LightGBM | Cùng 12.504 nhãn. So mốc trung vị, hồi quy, rừng và cây tăng cường. MAE và RMSE ưu tiên khác nhau |
| 10–11 | Dự đoán → 4128020 → Chạy dự đoán → Hiện thời lượng thực và sai số | So kết quả tính lại với dự báo lưu và nhãn thật |
| 11–12 | Phân tích → Trên 24 giờ, trở lại Mô hình | Giải thích đuôi dài, ACC@30 và giới hạn đánh giá hồi cứu |

<a id="loi"></a>
## Xử lý lỗi thường gặp

| Triệu chứng | Nguyên nhân cần kiểm | Cách xử lý an toàn |
|---|---|---|
| Không kết nối được Docker Engine | Desktop chưa chạy hoặc sai chế độ | Mở Desktop ở Linux containers, chờ `docker version` có Server |
| Port is already allocated | Cổng máy đang được dùng | Xem `docker ps`, đổi đúng biến cổng của dự án nếu cần, chạy lại phần A và dùng URL mới |
| Exit 137, JVM mất kết nối | Thiếu RAM hoặc tiến trình bị dừng | Xem log, đóng ứng dụng nặng, tăng RAM Docker, chạy tuần tự |
| No space left on device | Ổ chứa Docker hoặc artifacts đầy | Kiểm `docker system df` và dung lượng ổ. Tăng dung lượng trước khi chạy lại, giữ volume |
| Thiếu STORE_USER, VIEW_PASSWORD hoặc lỗi interpolation | Sai thư mục, thiếu `.env` hoặc giá trị trống | Máy mới chạy bootstrap. Máy cũ khôi phục đúng `.env`. `--env-file` của lệnh trước chỉ áp dụng lần đó |
| AccessDenied khi xem bảng | Nhầm tài khoản hoặc mật khẩu không khớp | Dùng cặp VIEW đúng của kho, kiểm `init`. Tạo lại `.env` không tự đổi mật khẩu user đã tồn tại |
| JAR tải lỗi hoặc sai hash | Mạng, proxy, tệp tải chưa đủ | Kiểm mạng và Maven, chạy lại bootstrap, giữ hash đã khóa |
| MinIO không healthy | Ổ đĩa, volume hoặc dịch vụ chưa sẵn sàng | Xem log MinIO và dung lượng, đợi healthy trước khi chạy init |
| Dashboard trống sau lần cài đầu | Chưa có batch thành công | Kiểm kho, API rồi chạy bước 4 một lần |
| Không tìm thấy snapshot đã có | Sai project, volume hoặc attempt | So `docker compose ps -a` với project `yantai-tlcn`, kiểm latest và ID. Dừng ghi nếu sai kho |
| Manifest sai hash hoặc thiếu bảng | Khác lượt, khác checkout hoặc tệp bị đổi | Chọn đúng Run, dùng verify_release, kiểm mã nguồn, giữ snapshot và bản sao gốc |
| Prefect trống | Chạy tạm, lọc ngày hoặc sai server | Kiểm API, bỏ lọc, so ID, dùng bước 4 cho lần chạy mới cần ghi lịch sử |
| JupyterLab thiếu token hoặc notebook | Chưa bật tools, sai cổng, sai mount | Chạy phần A, dùng token mới, kiểm `docker compose exec lab ls /work/notebooks` |
| Batch Failed | Lỗi ở task, thiếu JAR hoặc tài nguyên | Xem ngoại lệ đầu và log terminal, kiểm artifacts của lượt lỗi. Giữ latest đang phục vụ |
| Mô hình không tải được | Thiếu tệp, hash sai hoặc khóa phiên bản khác | Kiểm models của đúng attempt và image. Không chép mô hình từ lượt khác |
| CSV sai checksum | Khác nguồn, đổi encoding hoặc xuống dòng | Khôi phục đúng tệp từ gói, so lại SHA-256, giữ nguyên cấu hình |

<a id="dung"></a>
## Dừng, mở lại và xem log

Khi cần chẩn đoán, ở gốc dự án với Docker đang chạy, xem trạng thái và 60 dòng log gần nhất. Giữ log riêng vì có thể chứa thông tin phiên. Nếu không thấy dịch vụ, kiểm thư mục và project.

~~~powershell
docker compose ps -a
docker compose --profile tools logs --tail 60 minio init dashboard prefect
~~~

Chỉ chọn dòng phù hợp dưới đây khi đã lưu công việc, không có batch và không có người đang demo. Dòng đầu khởi động lại riêng giao diện. Dòng sau dừng các dịch vụ. Kiểm trạng thái bằng `docker compose ps -a`. Để mở lại dùng [phần A](#mo). Nếu có lỗi hãy xem log trước khi can thiệp vào kho.

~~~powershell
docker compose restart dashboard
docker compose --profile tools stop
~~~

**Bảo toàn dữ liệu.** Giữ `.env`, `artifacts`, `yantai-tlcn_objects`, `yantai-tlcn_prefect` và `yantai-tlcn_lock`. Tránh `down -v`, xóa volume, dọn Docker toàn máy hoặc reset Docker Desktop. Dữ liệu MinIO và lịch sử flow có thể mất dù CSV vẫn còn.

<a id="gh"></a>
## Giới hạn

- Một thành phố, một tệp lịch sử, nguồn đã ghi giao. Tồn cuối ngày là tái dựng trên những đơn có trong nguồn. Đơn chưa bao giờ ghi nhận giao có thể vắng mặt.
- Spark phục vụ thực hành mô hình dữ liệu, lịch sử, kiểm tra và công bố có phiên bản. Ở quy mô này pandas có lợi thế thời gian trên máy thử. Chưa đánh giá cụm máy, độ trễ sự kiện thật hay chịu lỗi phân tán.
- Vùng nhân viên được suy ra. Thiếu giờ hẹn và nhật ký phân công để đánh giá SLA, quy trách nhiệm hay điều phối trực tiếp. 485 phút chỉ là ngưỡng rà soát.
- F3 và cả bốn kỳ đã dùng trong phát triển. Chưa có tập độc lập giữ kín, thử nghiệm vận hành hoặc căn cứ cam kết giờ giao cho khách.
