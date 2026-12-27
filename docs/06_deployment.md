# Triển khai TLCN độc lập

1. Lấy toàn bộ cây Git TLCN hoặc giải nén gói mã nguồn, kiểm SHA-256 của gói. Thư mục làm việc phải chứa Dockerfile, docker-compose.yml và data/delivery_yt.csv.
2. Kiểm tra `python --version`, `docker version` và `docker compose version`. Docker Desktop phải khởi động Linux engine. Ưu tiên kiến trúc x86-64 như môi trường kiểm chứng. Đóng các tác vụ dùng nhiều RAM trước khi chạy batch. Không khởi chạy hai Spark job đồng thời trên máy nhỏ.
3. Làm theo [lệnh máy mới](../README.md#cai). Nếu có uv và không có Python trong PATH, chạy bootstrap bằng `uv run --no-project --python 3.11 python scripts/bootstrap.py`. Script chỉ cần thư viện chuẩn. Ghi nhận revision khi có Git và luôn kiểm lại byte CSV cùng 5 JAR. Không đặt đường dẫn tuyệt đối trong cấu hình.
4. Chạy `docker compose config -q` để kiểm cấu hình mà không in giá trị bí mật. Image yantai-tlcn:1 dùng Python 3.11 và bộ Spark 3.5.3 cùng Java từ image Apache. Hai image nền có digest. Lớp Python ban đầu dùng requirements.lock cho Linux. Lớp cuối áp dụng bốn phiên bản tương thích trong requirements-prefect.lock và kiểm Prefect API khi build. Hệ điều hành và gói apt phụ thuộc kho Debian ở thời điểm build. Khi không có mạng cần cache đúng các lớp và .deps, không thay tệp khác hash.
5. Mặc định Compose tạo mạng riêng, volume objects và volume lock cho khóa trên một máy. Dữ liệu được lưu ở bucket yantai-tlcn của MinIO riêng. Tên mạng và volume theo project yantai-tlcn. Không dùng cùng project name cho một thử nghiệm khác. Bản sao cô lập dùng tên project khác và các cổng host trống.
6. Đổi các biến UI_PORT, MINIO_PORT, LAB_PORT và PREFECT_PORT trong .env để tránh xung đột. Giữ cổng nội bộ. Chỉ công bố trên 127.0.0.1. Dashboard và Lab đọc với quyền giới hạn. Batch chạy với thông tin ghi trong mạng cục bộ. Không triển khai công khai cấu hình này.
7. Chọn chạy tạm hoặc lưu lịch sử Prefect theo README. Khi đổi mã, chạy lại bootstrap để nhận diện revision. Khi đổi lock hoặc Dockerfile, build lại. Không sửa mã khi đang chạy, pipeline so hash trước khi công bố.
8. Với môi trường chỉ đọc, chỉ mở lại khi có latest hợp lệ. Không chép riêng predictions.csv để thay thế toàn bộ snapshot.

Khi thử phục hồi, dùng cùng checkout với tên project, cổng, image, volume và đầu ra riêng. Kiểm tra mount trước khi chạy. Không xóa volume để sửa lỗi mật khẩu.
