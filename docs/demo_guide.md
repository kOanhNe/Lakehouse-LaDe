# Trình bày TLCN

## Chuẩn bị

Mở [hướng dẫn chạy](../README.md), hoàn tất batch và kiểm tra trạng thái trước khi trình bày. Chỉ cần mở lại kết quả trong buổi bảo vệ. Chuẩn bị notebook 06 và kết quả [replay](incremental_etl.md) trước để tránh phải huấn luyện lại khi demo.

## Trình tự kiểm chứng

1. **Prefect và MinIO.** Mở lượt batch đã hoàn tất với bảy tác vụ. Chỉ ra Bronze, Silver, Rejected và Fact trong warehouse. Đọc số dòng từ Delta trong notebook 01–04. Đếm tệp Parquet sẽ tính lẫn tệp cũ sau khi ghi đè.
2. **Tổng quan.** Chọn 13/09/2022. Có 12 đơn từ hôm trước, 971 lượt nhận và 965 lượt giao. Cuối ngày còn 18 đơn. Mở notebook 05 để kiểm tra cùng chỉ số theo ngày giao.
3. **Vùng giao.** Vùng 111 dẫn về số vượt ngưỡng, vùng 146 dẫn về tỷ lệ. Xem cả mẫu số và biểu đồ theo tuần. Dùng vùng của từng đơn khi đối chiếu.
4. **Trên 24 giờ.** Vùng 146 có 1.826 đơn kéo dài trên 24 giờ. Trong đó, 1.579 đơn nhận từ 08 giờ đến trước 11 giờ và ghi nhận giao từ 20 giờ đến trước 23 giờ hôm sau. Nêu dữ liệu còn thiếu để kiểm tra giả thuyết cập nhật theo đợt.
5. **Giờ nhận.** Đối chiếu hàng 6 và 10 giờ của vùng 111, rồi vùng 115. Tại vùng 115, 136/349 đơn nhận lúc 6 giờ vượt ngưỡng. Đọc tỷ lệ cùng quy mô mẫu, tránh kết luận nhân quả.
6. **Shipper.** Bộ lọc dùng vùng chính cả kỳ. So với lịch sử của shipper 1426 trong notebook 03 và vùng giao trên từng đơn. Chỉ số 1.981 minh họa sai lệch khi gán ngược vùng hiện tại.
7. **ETA.** Chỉ rõ giới hạn 12 đơn dương mỗi shipper mỗi ngày ở Protocol B. Mở notebook 06 để giải thích Bảng 4.8, đặc biệt đơn 2053494 được dự báo nhưng không được chấm.
8. **Phát lại.** Cho xem đơn 1213589 trước nhận, sau nhận và sau giao. Mốc 08:18:01 mới hiển thị thời lượng 101 phút. Giải thích vì sao giờ giao và GPS sau giao không được dùng cho chính dự báo đó.

## Khi cần đối chiếu

Nếu dashboard ẩn dữ liệu, kiểm tra lượt mới nhất và mã công bố trong MySQL. Một ca kiểm thử tích hợp cố ý làm gián đoạn Serving sẽ tạo lượt Failed trên Prefect, có bảng và khóa riêng. Đối chiếu đúng UUID trong hồ sơ nghiệm thu.
