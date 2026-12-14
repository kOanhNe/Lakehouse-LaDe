# Minh họa vòng đời đơn

Replay đọc hai mốc trong CSV, ghi sự kiện nhận và giao vào Bronze Events, sau đó cập nhật trạng thái đơn bằng Delta MERGE. Đây là phát lại lịch sử cục bộ. Việc xử lý nguồn sự kiện trực tiếp thuộc hướng KLTN.

Ở mỗi mốc, chỉ sự kiện xảy ra **trước** mốc đó được nhìn thấy. Với đơn 1213589 ngày 13/09/2022, lúc 06:37:00 chưa có sự kiện. Lúc 06:37:01 đơn ở trạng thái OPEN. Lúc 08:18:01 đơn đã DELIVERED với thời lượng 101 phút. Đơn ghi nhận giao với thời lượng 0 vẫn kết thúc vòng đời và có nhãn không hợp lệ.

Chạy từ thư mục dự án với một thư mục kết quả mới.

~~~powershell
docker compose exec -T jupyter python -m scripts.checks.verify_replay --warehouse reports/tlcn-runs/replay --batch-hours 5000 --demo
~~~

Chương trình ghi `replay_verification.json`, kiểm tra dừng giữa lúc ghi bảng và xác nhận checkpoint, rồi so trạng thái cuối với cách tính batch trên 15 trường. Dữ liệu đã ghi nằm trong thư mục riêng. Giữ checkpoint cùng hai bảng Delta. Không dùng lại một checkpoint cho nguồn khác.

Để xem đến một mốc tùy chọn, chạy [flow replay](../pipeline/incremental_flow.py) với kho riêng. Có thể chạy tiếp với cùng đường dẫn và mốc muộn hơn.

~~~powershell
docker compose exec -T jupyter python -m pipeline.incremental_flow --source data/delivery_yt.csv --warehouse reports/tlcn-runs/one-order --until 2022-09-13T06:37:01 --batch-hours 5000 --verify
~~~

[Batch bảy tác vụ](../pipeline/README.md) hoạt động độc lập với replay.
