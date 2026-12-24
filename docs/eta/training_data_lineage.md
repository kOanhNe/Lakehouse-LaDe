# Từ dữ liệu gốc đến Bảng 4.8

Câu hỏi duy nhất của thực nghiệm chính là thời lượng từ lúc shipper nhận đơn đến lúc ghi nhận giao. Mỗi dòng dự báo có một mã đơn dạng chuỗi và một mốc nhận theo giờ Yên Đài. Đơn giao qua nửa đêm vẫn dùng hiệu hai timestamp đầy đủ.

## Ba nguồn kết quả

| Đầu ra | Tạo mẫu, huấn luyện và chấm | Cách đọc |
|---|---|---|
| Bảng 4.8, notebook 06 | CSV → pandas → 12.519 lượt nhận → 12.504 nhãn dương | So sánh ba phương pháp trên cùng mã đơn và mốc nhận |
| Protocol B, bảng `eta_safe_metrics` | Bronze Delta → pandas → tối đa 12 đơn dương mỗi shipper mỗi ngày → 7.610 nhãn mỗi seed | Minh họa trong batch. Tỷ trọng shipper nhiều đơn giảm, nhãn dương chỉ biết sau giao |
| Spark, bảng `ml_metrics` | Đặc trưng từ sự kiện Bronze, nhãn từ Fact, cắt ngày 01/10 | Tám biến số và hai biến phân loại. 169.412 đơn fit, 25 nhãn chưa có ở ngày cắt, 36.625 đơn chấm |

Ngày cắt và cỡ mẫu Spark có thể thay đổi khi dùng tham số khác mặc định. Dòng Spark LR trong MySQL không thay thế dòng hồi quy NumPy. MAE của ba tập trên không dùng để xếp hạng lẫn nhau.

## Thực nghiệm từ CSV

[Cấu hình cố định](../../config/eta-phase1-v3.yaml) ghi SHA-256, thứ tự 21 đặc trưng, seed 42 và các mốc ngày. [Mã tạo tập](../../src/eta/dataset.py) tách lượt nhận khỏi bảng nhãn trước khi chia thời gian. Mốc kết thúc của mỗi cửa sổ là cận loại trừ.

| Mục đích | Ngày nhận năm 2022 | Điều kiện nhãn | Số đơn |
|---|---|---|---:|
| Fit | Trước 30/08 | Giao trước 30/08 | 133.147 |
| Chọn điểm dừng | 30/08–05/09 | Giao trước 06/09 | 8.802 |
| Hiệu chỉnh khoảng | 06–12/09 | Giao trước 13/09 | 8.656 |
| Dự đoán | 13–24/09 | Tất cả lượt nhận hợp lệ | 12.519 |
| Chấm | Cùng cửa sổ | Ghép một–một theo mã, có thời lượng dương | 12.504 |

Ví dụ, đơn `2053494` vẫn nhận dự báo dù sau đó được ghi nhận giao cùng phút. Có 15 lượt không đủ nhãn để chấm. Bộ dự báo không dùng tình trạng này để quyết định yêu cầu nào được dự đoán.

1. Trung vị theo vùng của đơn và khung bốn giờ lấy từ tập fit. Nhóm dưới 30 đơn dùng trung vị chung của tập fit.
2. Hồi quy tuyến tính NumPy có hệ số chặn, giải bình phương tối thiểu với `numpy.linalg.lstsq`. Dự báo âm được chặn tại 0.
3. LightGBM học ba phân vị 0,1, 0,5 và 0,9. Sau khi chặn âm và sắp xếp, giá trị giữa là P50 công bố. Hiệu chỉnh khoảng chỉ đổi hai cận. Một số hàng bị giao cắt phân vị nên lấy trực tiếp bộ cây 0,5 cho MAE khác.

Hai mô hình dùng cùng 21 cột và trung vị điền khuyết học từ tập fit. [Chương trình đối chiếu](../../scripts/checks/doi_chieu_lr.py) so lại cấu hình, mã đơn, thời điểm, nhãn, trung vị vùng–giờ và P50 đã ghi. MAE là trung bình sai số tuyệt đối tính bằng phút. ACC@30 là tỷ lệ có sai số tuyệt đối không quá 30 phút.

## Giới hạn thông tin

- Lịch sử chỉ dùng sự kiện trước thời điểm nhận, loại sự kiện trùng thời điểm. GPS nhận phải có timestamp không muộn hơn thời điểm nhận. Lịch sử hoàn tất dùng đích của đơn đã giao. Khoảng cách địa lý không mô tả đường đi thực tế.
- Đơn 0 phút kết thúc trạng thái chờ sau khi đã thấy sự kiện giao trong thử nghiệm P50. Đơn đó không tham gia trung bình thời lượng. Protocol B giữ quy tắc lịch sử cũ và chọn bằng băm xác định trên tập dương.
- [Các phép thử](../../tests/test_eta_v3.py) che nhãn tương lai và kiểm tra cửa sổ. [Kiểm tra bổ sung](../../tests/test_tlcn.py) bắt mã bị mất số 0 đầu, mã trùng, lệch timestamp, nhãn hoặc dự báo.
- Protocol P của nhánh KLTN đặt câu hỏi về thời gian còn lại sau một lượt giao. P50 ở đây là phân vị trung vị tại lúc nhận. Tập phát triển Yên Đài đã được dùng khi thiết kế, chưa có đánh giá độc lập trên dữ liệu mới.

## Đối chiếu TLCN theo bản Kiến trúc

Xem [đường dữ liệu, quy tắc hàng chờ và phép che](../TLCN_ARCHITECTURE.md). P50 đọc CSV riêng. 7.610 mã chấm B nằm trong 12.504 mã P50 nhưng khác giá trị hàng chờ ở 5.613 mã. Trong bốn summary.json của ml-1213, p50 và hai lần chạy trong ZIP, chỉ hai số thực trong interval khác ở phần thập phân cuối. Không dùng SHA-256 của một nhóm để xác nhận nhóm kia. Xem `reports/tlcn/chinh-ly-20261218/checksum.json`.
