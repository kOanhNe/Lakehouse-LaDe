# Xử lý lỗi theo bước

| Triệu chứng | Cách kiểm tra và khắc phục |
|---|---|
| Compose báo thiếu STORE_USER, STORE_PASSWORD, VIEW_USER hoặc VIEW_PASSWORD | Mở đúng thư mục chứa docker-compose.yml. Chạy `python scripts/bootstrap.py`, sau đó `docker compose config -q`. Nếu đã chép mẫu trống trên **máy mới chưa có dữ liệu**, giữ mẫu đó dưới tên khác rồi chạy lại bootstrap. Nếu máy đã có volume, dùng đúng .env ban đầu. Tùy chọn --env-file của một lệnh không tự áp dụng sang lệnh sau |
| Không mở được Docker | Mở Docker Desktop, chọn Linux containers, chạy `docker version` đến khi thấy Server. Kích hoạt .venv không khởi động Docker |
| Hash CSV sai | Lấy lại đúng file nhị phân trong gói hoặc Git. Không mở rồi lưu lại bằng Excel. Dùng `Get-FileHash data/delivery_yt.csv -Algorithm SHA256` đối chiếu config/source.sha256. Không sửa hash để bỏ qua |
| Không tải được JAR | Xem tên tệp báo lỗi, kiểm proxy và HTTPS. Chạy lại bootstrap. Có thể đặt đúng JAR công khai trong .deps theo tọa độ ở config/jars.json, script vẫn kiểm hash |
| Lỗi import Prefect, FastAPI hoặc thư viện native | Dùng Dockerfile và cả hai lock ở cùng phiên bản. Chạy lại `docker compose up -d --build`, dùng image yantai-tlcn:1. Không chạy bằng Python của dự án khác |
| Port bị chiếm | Sửa cổng localhost trong .env rồi up lại. Truy cập theo cổng mới. Endpoint nội bộ vẫn là minio:9000 và prefect:4200 |
| MinIO từ chối đăng nhập | Dùng đúng cổng Console, tài khoản trong .env của đúng project và volume. Kiểm `docker compose ps -a`, `docker compose logs --tail 30 init`. Không xóa volume để thử mật khẩu |
| Không thấy notebook | Bật profile tools, mở đúng Lab, chọn /work/notebooks. `docker compose exec lab jupyter server list` hiển thị token cục bộ. Dùng cổng host đã cấu hình |
| Không thấy flow trong UI | Batch mặc định chạy server tạm. Bật dịch vụ prefect trước và chạy lệnh có PREFECT_API_URL trong README. Không thể nhập lại lịch sử server tạm đã thoát |
| Dashboard trống, lỗi đọc hoặc vẫn hiển thị lượt trước | Tìm PUBLISHED và kiểm latest. Lần thử thất bại không đổi latest. Kiểm `docker compose logs --tail 50 dashboard`. Mở lại trang khi lượt mới kết thúc. Không đổi đường dẫn bảng thủ công |
| Hết RAM hoặc exit 137 | Đóng ứng dụng nặng, dừng các job benchmark và training khác, tăng bộ nhớ Docker nếu có thể. Khởi động lại batch khi đủ tài nguyên, giữ nguyên lần dở để phân tích |
| Có lỗi giữa batch | Xem thông báo đầu tiên, mã run và attempt. Đối chiếu cấu trúc, schema, JAR, quyền ghi và dung lượng. Các lần chạy đầy đủ có đường dẫn khác nhau, cần dự trù dung lượng. Không xóa dữ liệu nghiệm thu |

Khi gửi log, ẩn token, mật khẩu và giá trị biến môi trường. Dùng `docker compose config -q` để kiểm tra thay vì chép toàn bộ cấu hình đã nội suy.
