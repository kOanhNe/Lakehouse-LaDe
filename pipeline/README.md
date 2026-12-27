# Batch và công bố trên một máy

Dùng [hướng dẫn cài đặt](../README.md). Container batch chạy `python -m pipeline.publish` tại /work. Điểm vào này gọi [run_batch](flow.py). Xem [tám tác vụ](../docs/figures/flow.svg). Thư viện Spark, Java và Prefect thuộc image. File CSV chỉ đọc được gắn tại /input/delivery_yt.csv. Các file trong artifacts là đầu ra. Đường dẫn Delta lấy từ manifest.

| Bước | Phép kiểm và kết quả |
|---|---|
| Bronze | So SHA, 17 cột, độ rộng mỗi dòng, khóa đơn và số dòng. Ghi nguyên bản bất biến ở raw theo SHA, sau đó tạo Bronze có metadata |
| Silver | Tách thời gian lỗi hoặc thời lượng không dương sang Rejected. Đối soát hợp hai tập với khóa Bronze. GPS thiếu có cờ riêng |
| Gold Star Schema | Suy ra vùng theo ngày. Kiểm mỗi đơn ghép đúng một phiên bản SCD2, tồn tại khóa ngày, giờ, vùng, AOI. Ghi Fact sau khi gắn khóa |
| Gold Aggregates | 10 bảng Gold qua lakehouse.gold. Tổng hợp vượt ngưỡng theo toán tử lớn hơn, không tính bằng |
| Timeline | Lưu mốc nhận, giao để truy vết. Đây là quan sát lịch sử |
| Training | Sau khi Spark dừng, đọc Bronze theo thứ tự CSV, tạo trạng thái khi nhận, huấn luyện F3 và ghi model, state, predictions, metrics, importance |
| Validate | Đọc lại Delta đúng UUID, version, schema, tệp và SHA. Tính lại bằng pandas từ CSV. Kiểm mô hình khi nạp lại, từng mã dự đoán, chỉ số và các mốc hồi quy |
| Publish | Xác nhận mã không đổi, lưu manifest bất biến, cập nhật latest có điều kiện và đọc ngược xác nhận |

## Giao thức

- run_id nhận diện lần chạy, attempt_id định danh không gian ghi thử. Bảng dùng `snapshots/<attempt_id>/<layer>/<name>` theo [layout](../src/lakehouse/layout.py). V3 có `bronze`, `silver`, `gold`, `ml`. V2 dùng đường dẫn phẳng và tập mô hình cũ. Mỗi bảng mới có phiên bản 0 và UUID riêng. Phiên bản 0 không đồng nghĩa các bảng của hai lượt là giống nhau. Các tệp model thuộc `models/<attempt_id>/`.
- Khi ghi, từng bảng có thể đã tồn tại trước bước kiểm tra toàn bộ. Một số kiểm tra khóa SCD2 thực hiện khi join. Đối soát độc lập với CSV diễn ra sau khi đã ghi thử. Chỉ công bố khi mọi kiểm tra thành công. Không mở snapshot bằng cách sắp xếp tên thư mục hoặc lấy file mới nhất.
- `pipeline.publication` dùng flock trên volume lock và If-Match theo ETag của latest, hoặc If-None-Match khi tạo lần đầu. Nếu mất phản hồi PUT, xác nhận byte của con trỏ bằng GET. Reader giữ một manifest cho màn hình đó. Khi đổi phiên đọc sẽ nhận con trỏ mới.
- Cơ chế này áp dụng trong một Compose trên một máy. Không đảm bảo ACID liên bảng, xử lý đúng một lần hay phục hồi sau mất toàn bộ ổ đĩa. Tài khoản quản trị có quyền thay đổi nội dung kho. SHA giúp phát hiện sai lệch so với manifest tin cậy.
- Nếu lỗi, xem log, giữ nguyên prefix của lần thử, sửa nguyên nhân rồi chạy lại batch. Khi chưa có lượt thành công, dashboard chưa có số liệu. Khi đã có lượt thành công, phiên đọc vẫn theo latest. Không sửa tay manifest hay hạ ngưỡng kiểm tra.
- Chỉ khi thật sự cần quay lại lượt trước còn đủ bảng và model tương thích, dùng `docker compose run --rm --no-deps --entrypoint python batch -m scripts.checks.rollback_snapshot RUN_ID SHA256` với định danh và hash manifest đã xác thực. Lệnh đổi latest sau khi kiểm lại. Không dùng trong buổi trình bày thông thường.

## Truy vết mã

`sources` là ánh xạ đường dẫn tương đối sang SHA-256 byte file đuôi .py, .yaml, .json, .sha256 dưới src, dashboard, pipeline, config. `code_sha256` là SHA-256 JSON của ánh xạ đã sắp khóa, dấu phân tách gọn theo dashboard.delta_reader.encode. Không bao gồm Dockerfile, script kiểm thử, notebook, dữ liệu, .env, model và tài liệu. CSV, model và Parquet có hash riêng. Revision ghi bởi bootstrap. Đối chiếu thêm hash từng file khi chạy bản chưa commit.

## Kiểm tra dữ liệu

[verify.py](verify.py) và [checks.py](checks.py) kiểm tập khóa, chiều, phân hoạch, KPI, trạng thái và dự đoán. [yantai.py](yantai.py) đối chiếu tập mã vùng 111 và [mốc Yên Đài](../config/regression.json). Nguồn vẫn khóa SHA-256, năm 2022, ngưỡng 485 phút và lịch F3. `state` chỉ phụ thuộc trực tiếp Bronze. `replay` dùng để kiểm tra chuỗi sự kiện. Bốn tệp dự đoán và `summary.json` lưu ngoài 24 bảng.
