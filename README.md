# Lakehouse-LaDe · Tiểu luận chuyên ngành

**Xây dựng Data Lakehouse cho vận hành giao hàng chặng cuối tại thành phố Yên Đài (Yantai)**

Dùng CSV LaDe-D để đối soát từng đơn, số dư cuối ngày và lịch sử vùng hoạt động. Spark ghi các bảng Delta trên MinIO. Prefect điều phối batch, kiểm dữ liệu và công bố một phiên bản. Streamlit đọc bằng delta-rs và tài khoản chỉ đọc. Phần ETA so sánh Linear Regression, Random Forest và LightGBM với trung vị lịch sử.

## 1. Máy mới

Cần Docker Desktop đang chạy Linux containers, Python 3.11 trở lên và kết nối mạng để tải image, gói Python và JAR. Dùng PowerShell tại thư mục gốc của **bản TLCN**. Nếu máy dùng trình khởi chạy Python của Windows, có thể thay `python` bằng `py -3.11`. Không cần kích hoạt môi trường ảo trên máy chủ. Bản Git có sẵn [CSV Yantai](data/delivery_yt.csv) và [SHA-256 chuẩn](config/source.sha256).

~~~powershell
python scripts/bootstrap.py
docker compose up -d --build
docker compose run --rm --no-deps batch
docker compose ps -a
~~~

Dừng khi một lệnh báo lỗi. Script đầu tạo `.env` nếu chưa có, tải năm JAR từ Maven theo [danh sách khóa](config/jars.json) và kiểm SHA-256. Chạy lại giữ nguyên tài khoản. Hãy để script tự sinh bí mật trên máy mới. Các dòng trống ở `.env.example` chỉ mô tả tên biến. Không lấy thông tin đăng nhập từ máy cũ.

Đợi `PUBLISHED` và trạng thái Prefect `Completed` rồi mở [dashboard](http://127.0.0.1:18511). Container `init` thoát với mã 0 là bình thường. Batch cần thời gian tạo bảng, huấn luyện F3, tải lại model và kiểm kết quả. Không cần chuẩn bị model, dự báo, manifest, image riêng của tác giả hoặc bản KLTN.

## 2. Mở lại để demo

Nếu đã có lượt công bố hợp lệ trên volume của dự án, chỉ chạy hai lệnh sau. Giữ nguyên `.env`, tên dự án Compose và volume.

~~~powershell
docker compose up -d
docker compose ps -a
~~~

| Trang | Cách mở |
|---|---|
| [Streamlit](http://127.0.0.1:18511) | Chọn Tổng quan → Chất lượng → Truy vết → Mô hình → Dự đoán |
| [MinIO Console](http://127.0.0.1:19001) | Xem `VIEW_USER` và `VIEW_PASSWORD` trong `.env` tại máy. Dùng tài khoản chỉ đọc để trình bày. Quản trị cục bộ dùng `STORE_USER` và `STORE_PASSWORD`. Bucket `yantai-tlcn` |
| [JupyterLab](http://127.0.0.1:18888/lab) | Bật dịch vụ bên dưới, lấy token trong terminal. Mở [hai notebook](notebooks/README.md) dưới `/work/notebooks` |
| [Prefect](http://127.0.0.1:14200) | Bật trước lượt muốn theo dõi, đợi API sẵn sàng rồi chạy batch trỏ về máy chủ này |

~~~powershell
docker compose --profile tools up -d lab prefect
docker compose exec lab jupyter server list
Invoke-RestMethod http://127.0.0.1:14200/api/health
~~~

Nếu muốn ghi lịch sử trên Prefect UI, chờ API trả về thành công rồi dùng lệnh sau **thay cho lệnh batch ở mục 1**. Mỗi lần gọi tạo một lượt đầy đủ mới. Chế độ mặc định dùng Prefect tạm trong container batch, nhật ký của lượt đó không tự chuyển vào máy chủ vừa mở.

~~~powershell
docker compose run --rm --no-deps -e PREFECT_API_URL=http://prefect:4200/api batch
~~~

Không chiếu nội dung `.env` hoặc token. Sau khi trình bày có thể dùng `docker compose --profile tools stop`. Giữ volume nếu cần mở lại.

## 3. Bằng chứng và phạm vi

- Xem `artifacts/<run_id>/manifest.json`, `manifest.sha256`, `ml/metrics.csv`, `ml/predictions.csv` và `ml/summary.json`. Các lần thử dở dang có thể có `attempt.json` và chưa được công bố. Con trỏ được đọc từ `_manifest/latest.json` của MinIO.
- `src/lakehouse` chứa quy tắc Spark. `pipeline` ghi, đối soát và công bố. `src/eta` dựng lịch sử tại lúc nhận. `dashboard` đọc theo phiên bản đã chốt. `scripts` và `tests` phục vụ thực nghiệm.
- Chỉ kiểm chứng batch trên một máy với CSV đã đăng ký. Vùng nhân viên là vùng suy ra từ đơn. Ngưỡng 485 phút dùng để rà soát. Dữ liệu thiếu hạn giao để kết luận SLA. F3 là tập lịch sử đã dùng trong phát triển. Các phân vị là biến thể của LightGBM.

[Triển khai chi tiết](docs/06_deployment.md) · [Demo](docs/demo_guide.md) · [Quy trình batch](pipeline/README.md) · [Chất lượng](docs/00_data_audit.md) · [Star Schema](docs/star_schema.md) · [ETA](docs/ml.md) · [Tái lập](docs/reproducibility.md) · [Xử lý lỗi](docs/troubleshooting.md)
