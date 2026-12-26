# Mô hình sao trong một snapshot

Mỗi dòng fact là một order_id hợp lệ. Có hai vai trò cho dim_date (ngày nhận, ngày giao), dim_hour cho giờ nhận, dim_aoi cho điểm, dim_region cho vùng của đơn và dim_courier cho lịch sử vùng hoạt động.

~~~mermaid
erDiagram
  DIM_DATE ||--o{ FACT : accept_date_key
  DIM_DATE ||--o{ FACT : delivery_date_key
  DIM_HOUR ||--o{ FACT : accept_hour_key
  DIM_COURIER ||--o{ FACT : courier_sk
  DIM_REGION ||--o{ FACT : region_sk
  DIM_AOI ||--o{ FACT : aoi_sk
~~~

Vùng hoạt động của một nhân viên trong ngày được suy ra từ vùng có nhiều đơn hợp lệ nhất, hòa thì chọn region_id nhỏ hơn. Tạo phiên bản khi vùng thay đổi, hiệu lực từ effective_date đến trước end_date. Phiên bản cuối có is_active và ngày kết thúc quy ước 9999-12-31. Các ngày không có đơn không tạo thay đổi. Đơn ghép theo courier_id và ngày nhận. Khóa surrogate chỉ có nghĩa trong snapshot.

Không dùng vùng suy ra từ cả ngày để dự báo lúc nhận. Không coi đây là hồ sơ điều chuyển. Gắn vùng mới nhất cho toàn bộ quá khứ làm đổi vùng hoạt động của 1.981 đơn trên mẫu Yantai. Vùng của đơn vẫn giữ nguyên. Chi tiết thực nghiệm ở scripts/bench_semantics.py.
