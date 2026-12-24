# Đồng bộ báo cáo TLCN sau khi tách nhánh

Tài liệu đối chiếu với `TLCN_LaDe_Kien_truc.docx`. Giữ bản Word gốc và bằng chứng [v3.1.0](https://github.com/kOanhNe/Lakehouse-LaDe/tree/v3.1.0) để truy vết. Bản đầy đủ được lưu tại [kltn](https://github.com/kOanhNe/Lakehouse-LaDe/tree/kltn). Những số liệu của đợt TLCN phải đi cùng mã lượt chạy mới.

## Đối chiếu theo bản Kiến trúc

| Vị trí | Nội dung cập nhật và lý do |
|---|---|
| Trang tên, mục 1.3 và Bảng 1.1 | Giữ tên đề tài, bốn mục tiêu và phạm vi phân tích hồi cứu tại Yên Đài. Phần ML là minh họa khai thác dữ liệu. |
| Hình 3.1–3.3, Hình 4.5 | Dựng từ CSV theo Phụ lục B, ghi đơn vị, điều kiện thời lượng dương và trục log nếu dùng. Khoảng giờ tính theo giờ nhận. |
| Hình 3.4, Bảng 3.6 | Dùng [sơ đồ hiện hành](../README.md). Tách đường CSV → pandas của Bảng 4.8 khỏi batch. Replay có kho riêng. Ghi sáu dịch vụ, gồm MinIO Init kết thúc sau khi tạo bucket. |
| Hình 3.5, Bảng 3.8–3.10 | Một Fact, năm chiều, sáu khóa. SCD2 suy ra từ các đơn Silver theo ngày nhận, hòa chọn mã nhỏ. Hình minh họa theo shipper 1426 chỉ là trích đoạn lịch sử. |
| Mục 3.6 và **Hình 3.6** | Thay sơ đồ tám bước bằng bảy bước ở dưới. Bỏ tác vụ Protocol P. Ghi rõ các bước 5, 6 cũng ghi chỉ số sang MySQL. |
| Bảng 3.13, mục 3.7 | Bổ sung `agg_daily_balance`, `agg_duration`, `agg_region_hourly`, `agg_sensitivity` và `agg_scd2`. Dùng số đếm nguyên `over_threshold`. |
| Hình 4.1, **Hình 4.2**, Hình 4.3–4.4 | Dùng sáu dòng đầu health-final.txt và ảnh Prefect, MinIO của dự án TLCN. Ghi UUID Prefect và mã MySQL cùng lần chạy. Chọn flow batch toàn bộ Yên Đài, tránh lấy flow có dữ liệu kiểm thử hoặc flow replay. |
| Bảng 4.1–4.4 | Dùng số dòng và khóa phân biệt khi đọc Delta, sáu phép so khóa và báo cáo pytest mới. Kiểm thử lỗi giữa bước Serving dùng bảng tạm riêng. |
| Bảng 4.5–4.7 | Giữ ngày 13/09 và hai khung giờ 06, 10 tại vùng 111, 115. Nêu cả tử và mẫu. Vùng 146 chiếm 1.826/2.650 đơn trên 24 giờ, tách nhóm này thay đổi mạnh trung vị của vùng. |
| Hình 4.6–4.9 | Dùng Tổng quan, Vùng giao, Giờ nhận và Shipper. Thẻ Trên 24 giờ lưu riêng. Bỏ phép suy ngược số đơn từ tỷ lệ đã làm tròn. Ví dụ, khung 10 giờ có đúng 6.406 đơn vượt, trước đây giao diện ước tính 6.404. |
| **Hình 4.10** | Dùng thẻ ETA minh họa. Protocol B giới hạn tối đa 12 đơn dương mỗi shipper mỗi ngày. Ghi MAE trung bình ba seed trên 7.610 nhãn mỗi seed. Giải thích thiên lệch chọn mẫu. |
| **Bảng 4.8** | Ghi nguồn ngoại tuyến CSV, không lấy dòng Spark LR trong `ml_metrics`. Kiểm tra cùng 12.504 nhãn sau dự báo 12.519 ứng viên. Nêu 15 lượt không chấm. |
| Bảng 4.9 và C.2 | [Ablation 4/6/21, seed 42](TLCN_ARCHITECTURE.md). Đối chiếu từng mã và nhãn, giữ giới hạn về quá khớp. |
| Bảng 4.10, 4.11, mục 4.7 và Chương 5 | Phân biệt mốc quan sát loại trừ, trạng thái đã giao và nhãn dương. Giữ giới hạn thiếu giờ hẹn, lịch ca và nguồn dữ liệu độc lập. Đưa tích hợp 21 biến trên Spark sang hướng KLTN. |
| Phụ lục A và tài liệu tham khảo | Bỏ đường dẫn cũ đến Protocol P, Operations và benchmark mở rộng. Dẫn đúng commit TLCN ở các mục dùng mã và kết quả mới. Giữ tham chiếu cũ khi mô tả phiên bản lịch sử. |

~~~mermaid
flowchart LR
    A["1. Bronze"] --> B["2. Silver và Rejected"]
    B --> C["3. Courier SCD2"] --> D["4. Star Dimensions"]
    D --> E["5. ETA lúc nhận · B"] --> F["6. Fact và Spark baseline"]
    F --> G["7. MySQL Serving"]
~~~

## Phụ lục B · Phép đếm

Hai script đã có trong `scripts/checks/`. Thay lệnh chạy ở thư mục gốc v3.1.0 bằng các lệnh trong [README](../README.md). Thêm tùy chọn `--hinh reports/tlcn-runs/charts` vào lệnh đối soát khi cần dựng biểu đồ. Dùng đường dẫn đầu ra mới.

- 206.431 mã duy nhất, 369 dòng bằng 0, 206.062 đơn dương. Có 2.987 đơn qua ngày, trong đó 337 đơn tối đa 24 giờ.
- P90 toàn kỳ là 497 phút. P90 xấp xỉ trên tập fit Spark là 485 phút. Điều kiện đếm là lớn hơn 485.
- Ngày 13/09, đầu ngày 12, nhận 971, giao 965, cuối ngày 18. Nhóm nhận từ 08 giờ đến trước 11 giờ có 17.303/133.189 đơn vượt.
- Trong nhóm trên 24 giờ ở vùng 146, có 1.579 đơn đồng thời nhận từ 08 giờ đến trước 11 giờ và giao từ 20 giờ đến trước 23 giờ ngày kế tiếp. Đó là phân bố mốc ghi nhận, chưa xác định được nguyên nhân.
- SCD2 trên Silver có 203 shipper và 226 phiên bản. Chọn mã nhỏ hơn khi hòa cho 23 lần chuyển. Ưu tiên mã lớn thay đổi 9 cặp shipper–ngày và còn 11 lần chuyển. Không dùng kết quả tính từ toàn bộ CSV để thay thế kết quả này.

## Phụ lục C · Bảng 4.8

[Đặc trưng và điều kiện chấm](eta/training_data_lineage.md) · [Cấu hình](../config/eta-phase1-v3.yaml) · [Đối chiếu bằng NumPy](../scripts/checks/doi_chieu_lr.py)

| Phương pháp | MAE (phút) | ACC@30 |
|---|---:|---:|
| Trung vị vùng và khung bốn giờ | 136,67 | 16,26% |
| Hồi quy tuyến tính NumPy với hệ số chặn | 117,08 | 18,24% |
| LightGBM P50 sau sắp thứ tự phân vị | 94,85 | 32,56% |

Tập fit có 133.147 đơn, chọn điểm dừng trên 8.802 đơn và hiệu chỉnh khoảng trên 8.656 đơn. Cửa sổ 13–24/09 là tập phát triển. Cả ba phương pháp dùng cùng mã và thời điểm nhận khi chấm. P50 là giá trị giữa sau hậu xử lý, khác Protocol P. Chỉ dùng riêng bộ cây 0,5 sẽ cho MAE 95,07 phút.

## Phụ lục D · Tách hai đợt nghiệm thu

Lượt cũ dùng tag v3.1.0, tám tác vụ, mã Prefect `99ec1e08-38b5-4058-b0d9-86cd7a193616` và mã batch `1877e5a31c444c21b73d285dff7e8ca6` theo Bảng D.2 của Word gốc. Hình 4.2 cũ còn dẫn một lượt khác. Không chuyển các mã, kết quả 70/11 hay nhật ký 04, 06, 07 sang đợt TLCN.

Đợt TLCN dùng thư mục cục bộ `reports/tlcn-runs/`. Không đưa model, dữ liệu từng đơn, mật khẩu hay log thô lên GitHub. Dùng [hồ sơ TLCN](TLCN_ACCEPTANCE.md) để điền SHA, phiên bản công nghệ, kiểm thử, notebook và mã lượt chạy. Mỗi lần tái lập có mã riêng.

- **D.1** ghi lại SHA-256 của model huấn luyện mới, dự báo và báo cáo. Model mới khác checksum với model đã khóa. Đối chiếu cho thấy cùng mã, thời gian, nhãn và giá trị dự đoán trên toàn bộ 12.519 lượt.
- **D.2** dùng nhật ký Prefect, bản đọc lại Delta/MySQL trước và sau chạy lại, kết quả kiểm thử và replay. Giữ riêng trạng thái Failed được tạo có chủ ý trong kiểm thử phục hồi.
- **D.3** liệt kê từng notebook 00–06, số ô mã thực thi và kết quả từng tệp. Notebook 04 tính lại chỉ số từ Delta. Notebook 06 dùng model mới hoặc tự huấn luyện.

## Chọn ảnh cho cùng một lượt chạy

Trong thư mục bằng chứng cục bộ `reports/tlcn-runs/evidence/`, bộ ảnh `ui-final/` ứng với phiên bản Delta 2. Dùng các tệp dưới đây cho cùng một bộ hình. Để trình diễn phiên bản 3 đã lưu sau khi khởi động lại, dùng `services-restart/` cho Prefect và MinIO, `ui-restart/` cho Streamlit. Ghi lại UUID mới nếu chạy lại batch.

| Vị trí | Tệp hoặc thao tác |
|---|---|
| Hình 3.1–3.3, 4.5 | Bốn tệp theo số hình trong `charts/`, dựng từ CSV |
| Hình 3.6 | Sơ đồ bảy bước trong Word và [bản Mermaid](TLCN_ARCHITECTURE.md) |
| Hình 4.1 | Trích sáu dòng đầu `health-final.txt`. Ghi rõ đây là nhật ký dịch vụ |
| Hình 4.2 | `ui-final/prefect.png` cùng mã trong `ui-final/prefect.json` |
| Hình 4.3 và 4.4 | `ui-final/minio-warehouse.png` và `ui-final/minio-bronze.png` |
| Hình 4.6 và 4.7 | `ui-final/streamlit-0.png` và `ui-final/streamlit-1.png` |
| Hình 4.8 | `ui-final/streamlit-2.png`, đối chiếu thêm `gio-111.png` và `gio-115.png` trong cùng thư mục |
| Mục 4.4.3 | `ui-final/streamlit-3.png` bổ sung phần trên 24 giờ |
| Hình 4.9 và 4.10 | `ui-final/streamlit-4.png` và `ui-final/streamlit-5.png` |

Khi thay hình trong Word, cập nhật chú thích, tham chiếu chéo và danh mục hình, bảng, mục lục. Đối chiếu cả bản PDF sau khi xuất.
