# Đối soát Yantai

CSV gốc có 206.431 mã và 17 trường. Hợp đồng tên, thứ tự trong src/lakehouse/config.py. Thời gian phân tích là giờ địa phương Asia/Shanghai, gắn năm 2022. Trường ds chỉ là thuộc tính nguồn. Các cột accept_time, delivery_time là hai mốc nghiệp vụ.

1. Kiểm SHA trong config/source.sha256, schema, độ rộng và khóa. Khóa trống hoặc trùng làm dừng batch. Không âm thầm giữ một dòng.
2. Silver giữ khoảng thời gian dương. Dữ liệu đăng ký có 369 đơn 0 phút sang Rejected. GPS thiếu không đủ để loại đơn khỏi thống kê thời lượng. Đơn trên 24 giờ được giữ, có đối chứng khi bỏ nhóm này.
3. Ngày nhận gắn với khối lượng và thời lượng. Ngày giao gắn với số hoàn tất. Đối soát số dư với đếm trực tiếp từng ngày, kể cả ngày trống.
4. Lịch sử ETA lấy từ Bronze, giữ cả sự kiện làm thay đổi hàng đợi. Lọc nhãn dương khi chấm, không lấy thông tin tương lai. Xem [đặc trưng](ml.md).
5. Kiểm độc lập đọc lại CSV bằng pandas trong pipeline/checks.py và pipeline/verify.py. Hồi quy đặc thù trong config/regression.json tách khỏi bất biến về grain, khóa ngoại, phân hoạch, thời gian và liên kết. Các mốc chỉ áp dụng cho đúng bản CSV. Thay bộ dữ liệu cần đánh giá lại thiết kế.

Dùng `docker compose run --rm --no-deps --entrypoint python batch -m scripts.bench_semantics --csv /input/delivery_yt.csv --out /artifacts/doi-soat` để tính đối chứng trong thư mục mới.
