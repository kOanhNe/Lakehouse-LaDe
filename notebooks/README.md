# Notebook trình diễn

Sau khi có bản công bố đầu tiên, chạy `docker compose --profile tools up -d lab` ở gốc dự án rồi dùng `docker compose exec lab jupyter server list` để lấy token riêng. Mở http://127.0.0.1:18888/lab nếu dùng cổng mặc định. Token chỉ dùng trên máy của bạn.

- [01_van_hanh](01_van_hanh.ipynb) hiển thị kiểm tra chất lượng, cân đối theo ngày, hoạt động vùng và độ nhạy với đơn dài.
- [02_truy_vet](02_truy_vet.ipynb) tra cứu theo mã, đối soát nhóm KPI và kiểm tra tập chấm chung của các mô hình.

Chọn **Run All Cells** từ đầu mỗi notebook. Mỗi notebook cố định một manifest đã kiểm tra cho cả phiên. Nếu chạy batch mới, khởi động lại kernel rồi chạy lại từ đầu. Thư mục notebook được gắn chỉ đọc, có thể tải bản sao để lưu kết quả. Không sao chép token vào ảnh hoặc tài liệu.
