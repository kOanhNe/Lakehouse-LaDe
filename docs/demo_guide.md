# Trình diễn TLCN trong 5 phút

Mở Docker Desktop, chạy tại D:\lakehouse-project. [Hướng dẫn đăng nhập](../README.md#mo) dành cho máy đã công bố dữ liệu. Nếu chưa có snapshot, thực hiện [cài mới](../README.md#cai) trước.

~~~powershell
docker compose --profile tools up -d minio dashboard lab prefect
docker compose --profile tools ps -a
~~~

Đăng nhập MinIO bằng VIEW_USER và VIEW_PASSWORD trong .env. Lấy token bằng lệnh docker compose exec lab jupyter server list trong cửa sổ riêng, sau đó đóng cửa sổ đó trước khi chiếu. Không chiếu .env hoặc URL chứa token.

| Thời gian | Thao tác và điểm cần giải thích |
|---|---|
| 0:00–0:45 | [Chất lượng](http://127.0.0.1:18511) → [Prefect](http://127.0.0.1:14200). So mã flow với manifest, xem 8 tác vụ Completed. Validate đọc lại 24 bảng trước Publish. |
| 0:45–1:35 | [MinIO](http://127.0.0.1:19001) → yantai-tlcn → _manifest/latest.json → runs theo run_id → snapshots theo attempt_id. Ba tầng Bronze, Silver, Gold và nhánh ml. |
| 1:35–2:25 | [JupyterLab](http://127.0.0.1:18888/lab) và Truy vết. Đơn 1213589 có 101 phút. Đơn 2053494 vào Rejected vì 0 phút, có dự đoán nhưng bị loại khỏi mẫu chấm. |
| 2:25–3:30 | Đơn 3886595 nhận 13/09, giao 14/09. Trên Tổng quan chọn 13/09/2022. Số dư cuối ngày bằng 12 + 971 − 965 = 18. |
| 3:30–4:35 | **03 Dự đoán giao hàng** → nhập `4128020` → **Tìm đơn** → **Chạy lại mô hình** → **Đối chiếu kết quả thực tế**. So giờ dự báo LightGBM 12:40 với giờ giao 19:37. Mở **04 Đánh giá mô hình**. MAE F3 giảm 41,82 phút so với trung vị nhưng 8.433/12.504 đơn lệch quá 30 phút. |
| 4:35–5:00 | Chốt lại khả năng truy vết KPI, SCD2 và hai khóa ngày. Vùng hoạt động suy từ đơn. ETA chỉ đánh giá lịch sử, chưa xác nhận SLA. |

Để minh họa giờ giao trước khi mở kết quả thật, dùng đơn mặc định `1213589`. Đơn được nhận lúc 06:37 ngày 13/09. Trung vị nhóm dự kiến 10:58, LightGBM dự kiến 09:47. Chọn **Đối chiếu kết quả thực tế** để thấy đơn được giao lúc 08:18. Với đơn này LightGBM gần hơn. Đơn `4128020` là ví dụ ngược lại.

## Câu hỏi thường gặp

- **206.431 dòng cần Spark không?** pandas xử lý vừa bộ nhớ. Thực nghiệm khảo sát khả năng lưu phiên bản, kiểm tra khóa và phục vụ chỉ số trên dữ liệu đã tính trước. Chi phí khởi động và ghi bảng vẫn phải tính.
- **Nếu pipeline dừng giữa chừng?** Đọc latest đã kiểm chứng. Bảng của lần ghi dở không thuộc manifest này. Không đổi con trỏ thủ công.
- **Ablation cho biết gì?** Từ 4 lên 6 biến, MAE giảm nhưng ACC@30 cũng giảm. Với 21 biến, cả hai chỉ số tốt hơn trên F3. Cần đánh giá trên tập độc lập trước khi triển khai.
