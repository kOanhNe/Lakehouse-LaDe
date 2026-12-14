# Dữ liệu LaDe-D Yên Đài

[Schema](../config/schema.yaml) định nghĩa cột và vai trò khi tạo đặc trưng. [Cấu hình Delta](../src/lakehouse/config.py) xác định tên và thứ tự 17 trường Bronze. Năm 2022 và múi giờ Asia/Shanghai là quy ước khi đọc các chuỗi tháng–ngày.

| Nhóm trường CSV | Chuyển đổi và cách dùng |
|---|---|
| `order_id` | Chuỗi, duy nhất, không rỗng. Giữ nguyên số 0 ở đầu |
| `courier_id`, `region_id`, `city` | Shipper và vùng của đơn tại lúc nhận. Vùng chính lịch sử nằm trong bảng SCD2 |
| `aoi_id`, `aoi_type`, `lat`, `lng` | Điểm giao và khu vực nhỏ. Giả định biết đích khi nhận đơn |
| `accept_time`, `delivery_time` | Tạo `accept_ts`, `delivery_ts`. Mốc giao dùng để ghép nhãn sau khi dự báo |
| `accept_gps_time`, `accept_gps_lat`, `accept_gps_lng` | Tính khoảng cách lúc nhận nếu GPS hợp lệ và đã xuất hiện |
| `delivery_gps_time`, `delivery_gps_lat`, `delivery_gps_lng` | Đo chất lượng dữ liệu sau giao. Loại khỏi 21 biến của ứng viên |
| `ds` | Mã ngày gốc dạng chuỗi. Hai khóa ngày trong Fact lấy từ timestamp tương ứng |

Silver tính `delivery_minutes` bằng chênh lệch giây chia 60. Giá trị thiếu mốc thời gian, âm hoặc 0 vào Rejected. `day_gap` đếm số lần qua nửa đêm. `q_duration_gt24h` đánh dấu thời lượng lớn hơn 1.440 phút. Dữ liệu thiếu GPS hoặc khoảng cách bất thường vẫn có thể tính được thời lượng.

`courier_region_id` trong Fact là vùng chính của shipper vào ngày nhận. `region_id` mô tả từng đơn. `main_region_id` trong bảng tổng hợp shipper tính trên cả kỳ. Dùng đúng trường tùy theo [câu hỏi nghiệp vụ](demo_guide.md).
