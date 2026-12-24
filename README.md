# Xây dựng Data Lakehouse cho vận hành giao hàng chặng cuối tại thành phố Yên Đài (Yantai)

Tiểu luận chuyên ngành Kỹ thuật dữ liệu tại HCMUTE. Dự án xử lý dữ liệu giao hàng LaDe-D của Yên Đài, kiểm tra từng mã đơn từ CSV đến bảng sự kiện và công bố các chỉ số vận hành trên Streamlit. Thử nghiệm dự đoán thời lượng minh họa cách khai thác dữ liệu tại thời điểm nhận đơn.

[Phiên bản TLCN](https://github.com/kOanhNe/Lakehouse-LaDe/tree/main) · [Mã đầy đủ cho KLTN](https://github.com/kOanhNe/Lakehouse-LaDe/tree/kltn) · [Mốc nghiệm thu cũ v3.1.0](https://github.com/kOanhNe/Lakehouse-LaDe/tree/v3.1.0)

## Lý do lựa chọn bài toán

Một đơn nhận hôm qua và giao hôm nay góp vào hai chỉ số ở hai ngày khác nhau. Nếu chỉ nhóm theo ngày nhận, báo cáo sẽ bỏ sót lượng đơn chuyển ngày khi tính số đơn hoàn tất. Tương tự, gán vùng hiện tại của shipper cho mọi đơn cũ có thể làm sai số liệu từng vùng dù tổng toàn thành phố vẫn đúng. Lakehouse giữ lại các mốc và khóa cần thiết để kiểm tra những sai lệch này.

## Phiên bản MinIO và Delta Lake

Dùng Docker Compose ở thư mục gốc cùng tệp biến riêng. Xem [hướng dẫn chạy](pipeline/README.md) và [kiến trúc](docs/MinIO.md). Các hồ sơ và notebook GD3 giải thích quá trình phát triển, không phải lệnh triển khai hiện tại.

Spark nạp CSV bất biến, tách Silver và Rejected, xây dựng Fact với sáu khóa và tính chỉ số. Nhánh ETA lấy lịch sử từ Bronze, chỉ nạp mô hình đã khóa. Prefect kiểm tra rồi mới đổi danh mục công bố. Streamlit đọc phiên Delta đã chọn qua delta-rs bằng tài khoản chỉ đọc.

Để kiểm tra khi bảo vệ, mở Tổng quan ngày 13/09 rồi xem vùng 111. Chọn mã 1213589 ở trang dự đoán, tra cứu trước khi suy luận và chỉ mở kết quả thực tế ở bước cuối. Các ví dụ này là hồi cứu. Không dùng tập phát triển để cam kết giờ giao hoặc so trực tiếp Protocol B với P50.

## Phạm vi mã và dữ liệu

Dùng pipeline/publish.py, dashboard/v3.py và notebooks/V3_readonly.ipynb. Các entrypoint flow.py, app.py, adapter quan hệ, cấu hình dashboard cũ, notebook 00–06 và tài liệu nghiệm thu trước chuyển đổi chỉ thuộc lịch sử. Không ghép các tệp Compose cũ vào stack mới. Bộ CSV, mô hình khóa, các hồ sơ đối chứng và ảnh Docker cục bộ không có đầy đủ trong Git.
