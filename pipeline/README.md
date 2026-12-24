# Chạy bản chuyển đổi tại gốc dự án

Dùng PowerShell, Docker Desktop ở chế độ Linux và các ảnh đã kiểm trên máy này. Giữ nguyên tệp biến và volume. Với môi trường hoàn toàn mới, chỉ chạy `.venv/Scripts/python.exe scripts/init_v3.py` một lần khi chưa có debug-logs/v3.env. Không tạo lại bí mật cho kho đã có.

## Mở lại bản đã công bố

```powershell
docker compose --env-file debug-logs/v3.env config --services
docker compose --env-file debug-logs/v3.env up -d minio
docker compose --env-file debug-logs/v3.env up -d --no-deps dashboard
docker compose --env-file debug-logs/v3.env ps
```

Mở http://127.0.0.1:8501. Kiểm tra mã COMPLETED ở đầu trang với manifest đã giao. Nếu thiếu dữ liệu, kiểm tra nhật ký dịch vụ và quyền đọc. Không mở phiên mới nhất của từng bảng để thay thế.

## Khởi tạo mới trên máy đã có đủ đầu vào

Tệp CSV gốc, config, reports/tlcn-runs/p50, reports/tlcn/dashboard-v2/data, hai tệp đối chứng reference.json và historical.json cùng revision.json trong reports/tlcn/migration-minio-deltars/V3-20261221 là đầu vào bắt buộc. Hai tệp đối chứng dùng để kiểm kết quả và hiển thị lịch sử, không có kết nối tới cơ sở dữ liệu cũ. Không khởi chạy notebook huấn luyện. Cần 5 JAR trong debug-logs/v3-jars theo jars.csv. Không trỏ vào volume nghiệm thu.

```powershell
docker build -f docker/v3.Dockerfile --build-arg BASE=lade-tlcn-1213-jupyter:latest -t lade-v3-batch docker
docker build -f docker/v3.Dockerfile --build-arg BASE=lade-dashboard-v2:local -t lade-v3-ui docker
docker build -f docker/ui-v3.Dockerfile -t lade-v3-readonly docker
docker compose --env-file debug-logs/v3.env up -d init
docker compose --env-file debug-logs/v3.env wait init
docker compose --env-file debug-logs/v3.env run --rm --no-deps batch
docker compose --env-file debug-logs/v3.env up -d --no-deps dashboard
```

Chỉ chạy batch nếu chủ động muốn tạo phiên mới. Mỗi lần chạy tạo prefix mới, giữ bản cũ. Trước khi chạy sau thay đổi mã, tạo lại revision.json từ git rev-parse HEAD và SHA-256 của git diff HEAD theo local.py. Hash mã thực thi trong manifest tính riêng cả tệp chưa theo dõi. Kiểm ID ảnh nền trong BASELINE_AND_INVENTORY.md vì tag cục bộ có thể đổi.

## Kiểm tra và khôi phục

```powershell
docker compose --env-file debug-logs/v3.env run --rm --no-deps --entrypoint python batch -m pytest -p no:cacheprovider -q tests/test_minio_contract.py
docker compose --env-file debug-logs/v3.env run --rm --no-deps --entrypoint python batch /audit/reference_check.py
```

Dùng notebooks/V3_readonly.ipynb trong kernel sạch với môi trường đọc. Không chạy lại mã ghi của GD3. File TEST_MATRIX.csv và các log chỉ rõ phạm vi đã chạy. Lỗi trước khi đổi con trỏ giữ nguyên bản trước. Lỗi sau khi ghi cần đọc lại con trỏ và kiểm SHA-256 trước khi thử lại. Khóa tự nhả khi tiến trình kết thúc. Không xóa tệp để mở khóa. Khi cần quay lại bản tốt đã có trong đúng bucket, thay hai biến PowerShell bằng ID và SHA-256 manifest tin cậy, rồi chạy lệnh sau.

```powershell
docker compose --env-file debug-logs/v3.env run --rm --no-deps --entrypoint python batch -m scripts.checks.rollback_snapshot $runId $manifestSha
```

Nếu không có bản đúng, ngừng giao diện bằng `docker compose --env-file debug-logs/v3.env stop dashboard`. Không bật lại dịch vụ quan hệ, không xóa volume, không dùng VACUUM. Tệp docker-compose.v3.yml thuộc dự án thử riêng, chỉ dùng cho các kịch bản lỗi. Không chạy fault injection trên triển khai local.
