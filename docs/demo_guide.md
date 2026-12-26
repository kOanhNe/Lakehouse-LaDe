# Kịch bản demo 7 phút

Chuẩn bị trước buổi trình bày theo [README](../README.md). Nếu cần cho xem flow, bật Prefect và chạy batch có PREFECT_API_URL từ trước. Mở trang dashboard để kiểm tra run_id đã hoàn tất. Giữ file manifest, bảng metric, ảnh chụp và kết quả đối chứng của cùng lượt. Tắt chia sẻ màn hình khi lấy token hoặc đăng nhập.

| Phút | Thao tác | Điểm cần nói |
|---|---|---|
| 0–1 | Tổng quan → cân đối đơn theo ngày | Đơn giao hôm nay có thể là đơn nhận hôm qua. Hai khóa ngày giúp kiểm số dư trực tiếp |
| 1–2 | Phân tích → vùng giao, giờ nhận, nhóm trên 24 giờ | So đồng thời số lượng và tỷ lệ. 485 phút là ngưỡng rà soát. Dùng đơn dài để giải thích độ nhạy |
| 2–3 | Chất lượng → đọc run_id, số dòng và kiểm tra. Mở MinIO đã đăng nhập → bucket yantai-tlcn → _manifest/latest.json | Từ con trỏ đến runs/<id>.json, dùng attempt_id để tìm snapshots. Kiểm Bronze, Silver, Rejected, Fact, UUID và version |
| 3–4 | Truy vết → nhập mã hoặc chọn vùng và ngày. Chuyển sang notebook 02 | Chỉ ra dữ liệu nguồn, mã đơn, vùng giao và phiên bản vùng suy ra. Đối chiếu Fact tạo nên một nhóm Gold. Một bảng tổng hợp không giữ danh sách từng đơn |
| 4–5 | Mở Prefect, nếu đã bật từ đầu. Đối chiếu ID trong mục Chất lượng | Phân biệt ghi thử, kiểm tra và đổi latest. Trình bày kết quả thử lỗi đã lưu, không gây lỗi trên kho demo |
| 5–6 | Mô hình → xem số nhãn, MAE, RMSE, ACC và chi phí. Mở cửa sổ thời gian | Ba thuật toán trên cùng 21 biến, median là mốc thống kê. Chọn theo validation. F3 đã dùng trong phát triển |
| 6–7 | Dự đoán → giữ mã ứng viên mặc định → Chạy dự đoán → Hiện thời lượng thực | So lại với giá trị đã lưu, xem khoảng nếu chọn phân vị. Mở rộng phân tích sai số. Chưa có bằng chứng để hứa giờ giao chính xác |

Khi mất kết nối với Docker, trình bày ảnh thực đã chụp và manifest kèm hash. Nêu rõ đang dùng bằng chứng lưu từ trước. Không chạy lại huấn luyện ngay trong thời lượng bảo vệ.
