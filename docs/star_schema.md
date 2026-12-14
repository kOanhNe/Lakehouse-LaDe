# Star schema

```mermaid
flowchart LR
    courier["dim_courier_silver (SCD2)"] --> fact["fact_delivery_task_gold"]
    region["dim_region_gold"] --> fact
    aoi["dim_aoi_gold"] --> fact
    date["dim_date_gold"] -->|ngày nhận và ngày giao| fact
    hour["dim_hour_gold"] -->|giờ nhận| fact
    fact -.->|truy vết qua order_id| eta["eta_safe_gold"]
    eta --> scores["eta_safe_metrics_gold"]
```

Bảng sự kiện `fact_delivery_task_gold` có sáu khóa ngoại nối đến **năm bảng chiều**. Ngày nhận và ngày giao cùng dùng chiều ngày.

| Dimension | Khóa | Thuộc tính | Nối với fact bằng | Ghi chú |
|---|---|---|---|---|
| `dim_courier_silver` (SCD2) | `courier_sk` | `courier_id`, `region_id` (khu chính), `effective_date`, `end_date`, `is_active` | `courier_sk` (point-in-time join theo ngày nhận) | Lưu lịch sử đổi khu của shipper |
| `dim_region_gold` | `region_sk` | `region_id`, tâm (`centroid_lat/lng`), hộp bao (`min/max_lat/lng`), `distinct_aoi_observed` | `region_sk` | 17 dòng. Thuộc tính suy ra từ tọa độ đơn, dữ liệu không có tên khu |
| `dim_aoi_gold` | `aoi_sk` | `aoi_id`, `aoi_type`, `centroid_lat/lng` | `aoi_sk` | Mỗi `aoi_id` chỉ có 1 `aoi_type` (đã kiểm tra). 8.152 AOI xuất hiện trong Silver |
| `dim_date_gold` | `date_key` (yyyymmdd) | ngày, năm, tháng, tuần, thứ, tên thứ, cuối tuần | `accept_date_key`, `delivery_date_key` | Một chiều ngày có hai vai trò, phủ từ ngày nhận đầu tiên đến ngày giao cuối cùng |
| `dim_hour_gold` | `hour_key` (0-23) | buổi trong ngày (Sáng/Trưa/Chiều/Tối/Đêm) | `accept_hour_key` | 24 dòng |

`region_id`, `aoi_id`, `courier_id` vẫn được giữ trong fact làm khóa nghiệp vụ để truy vết về Bronze.

## Vì sao Fact có cả khóa vùng và khóa AOI

Trong CSV, 350 trên 8.163 AOI xuất hiện ở nhiều vùng. Khi chỉ tính các đơn có thời lượng dương trong Silver, con số này là 343 trên 8.152 AOI. Có thể kiểm tra bằng cách nhóm theo `aoi_id` và đếm số `region_id` phân biệt trên từng tập. Gán một vùng cố định cho mỗi AOI sẽ làm sai vùng của một số đơn. Vì vậy Fact lưu `region_sk` và `aoi_sk` riêng.

## Fact trung tâm
`fact_delivery_task_gold` có grain một dòng cho một đơn giao, khóa nghiệp vụ `order_id`. Khi dựng, pipeline kiểm tra số dòng không đổi sau khi gắn khóa, không khóa nào rỗng, mọi khóa ngoại đều tồn tại trong dimension tương ứng (`attach_dimension_keys`). `delivery_minutes` là nhãn sau giao.

## Lịch sử và kiểm chứng

Vùng chính mỗi ngày là vùng xuất hiện nhiều nhất trong các đơn dương của một shipper. Nếu hòa, chọn mã nhỏ hơn. Chỉ tạo phiên bản mới khi vùng chính thay đổi. Nối theo khoảng từ ngày hiệu lực đến trước ngày kết thúc. Quy tắc này dùng tổng hợp cả ngày để báo cáo lịch sử, nên không được dùng làm thông tin tức thời cho mô hình.

Trên Silver, 203 shipper có 226 phiên bản. Hai shipper có tổng cộng 23 lần chuyển. Nếu ưu tiên mã lớn khi hòa, 9 cặp shipper–ngày đổi kết quả và còn 11 lần chuyển. Dùng phiên bản mới nhất cho mọi ngày sẽ làm thay đổi vùng chính lịch sử của 1.981 đơn. Có 171 đơn mà vùng của đơn khác vùng chính tại ngày nhận. Hai con số đo hai hiện tượng riêng.

Bảng Rejected giữ nguyên lý do từ chối. Dữ liệu Protocol B truy vết bằng mã đơn. Mỗi dòng chỉ số tổng hợp của Protocol B ứng với một seed trong một lượt chạy. [Đối chiếu Delta và MySQL](../scripts/checks/verify_batch.py) kiểm tra số khóa khác nhau, sáu quan hệ, phiên bản shipper và dữ liệu khi chạy lại.
