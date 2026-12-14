# Nghiệm thu TLCN Yên Đài ngày 13–14/12/2026

[Mã xử lý và kiểm thử](https://github.com/kOanhNe/Lakehouse-LaDe/commit/9b5a613db72c89bad726eb0250ce04b647a8c746) · [Cấu hình image hoàn tất](https://github.com/kOanhNe/Lakehouse-LaDe/commit/73703398ac3ea88d482424f26262e6499f8a4829) · [Hướng dẫn tái lập](../README.md) · [Đối chiếu với bản Word](TLCN_REPORT_SYNC.md)

Dữ liệu và kiểm thử được chạy trong dự án Compose riêng. Các mã dưới đây thuộc đợt TLCN. Tag [v3.1.0](https://github.com/kOanhNe/Lakehouse-LaDe/tree/v3.1.0) và [nhánh kltn](https://github.com/kOanhNe/Lakehouse-LaDe/tree/kltn) cùng lưu mã đầy đủ ở `03026ba1c98ae89f89dc730632f2520c2fd23250`.

## Lượt chạy và tính nhất quán

| Lần đối chiếu | UUID của Prefect | Mã công bố MySQL | Tác vụ |
|---|---|---|---|
| Delta phiên bản 1 | `3f09f04c-ebd0-40b8-9453-8c9dd3728d7d` | `eaaba19be40543beacc2c94478d9bf83` | 7/7 |
| Delta phiên bản 2 | `970b6709-9f93-4428-8ea3-88d440f94cdd` | `285424c2d2ae4deeb399117514f81399` | 7/7 |
| Delta phiên bản 3, đọc lại sau khi khởi động Docker | `04d0a4ab-63b9-40a7-981b-622e150b50a8` | `06ae21870ea64d86af6faf82943edd98` | 7/7 |

Dùng phiên bản 2 để trích ảnh và nhật ký chạy notebook cùng đợt. Phiên bản 3 là lượt mới hơn đã có trên máy khi kiểm tra lại ngày 14/12. Mỗi tác vụ chạy một lần trong từng lượt trên. Trình tự là Bronze, Silver và Rejected, Courier SCD2, bốn chiều còn lại, Protocol B, Fact và Spark, cuối cùng là MySQL Serving.

[Chương trình đối chiếu](../scripts/checks/verify_batch.py) đọc lại 13 bảng Delta trên MinIO và 21 bảng MySQL. Số dòng bằng số khóa phân biệt trong từng bảng. Không có khóa rỗng hoặc khóa mồ côi trong sáu quan hệ của Fact. Mã đơn Silver và Fact trùng nhau, phiên bản shipper hợp lệ theo ngày nhận.

Để so sánh các lượt, chương trình bỏ mã và thời gian chạy, kiểm tra số dòng và so đa tập bằng `exceptAll` trên Delta. Với MySQL, chương trình sắp xếp nội dung trước khi tính SHA-256. Phiên bản 2 và 3 đều khớp với phiên bản 1. Bảng theo dõi các lần chạy được kiểm tra riêng vì mỗi lần chạy tạo thêm một bản ghi.

### Số dòng và số khóa phân biệt

Mỗi con số dưới đây đồng thời là số dòng và số khóa khác nhau. Dấu gạch chéo trong khóa biểu thị các cột của một khóa ghép.

| Delta | Khóa kiểm tra | Số dòng = Số khóa |
|---|---|---:|
| `delivery_bronze` | `order_id` | 206.431 |
| `delivery_silver` | `order_id` | 206.062 |
| `delivery_rejected` | `order_id` | 369 |
| `dim_courier_silver` | `courier_sk` | 226 |
| `fact_delivery_task_gold` | `order_id` | 206.062 |
| `eta_predictions_gold` | `order_id` | 36.625 |
| `pipeline_run_info` | `run_ts` | 1 |
| `eta_safe_gold` | `order_id` | 7.610 |
| `eta_safe_metrics_gold` | `seed` | 3 |
| `dim_region_gold` | `region_sk` | 17 |
| `dim_aoi_gold` | `aoi_sk` | 8.152 |
| `dim_date_gold` | `date_key` | 189 |
| `dim_hour_gold` | `hour_key` | 24 |

| MySQL | Khóa kiểm tra | Số dòng = Số khóa |
|---|---|---:|
| `dim_courier` | `courier_sk` | 226 |
| `dim_region` | `region_sk` | 17 |
| `dim_aoi` | `aoi_sk` | 8.152 |
| `dim_date` | `date_key` | 189 |
| `dim_hour` | `hour_key` | 24 |
| `agg_overview` | `pipeline_run_id` | 1 |
| `agg_region_daily` | `region_id` / `order_date` | 3.098 |
| `agg_hourly` | `accept_hour` | 19 |
| `agg_region_summary` | `region_id` | 17 |
| `agg_region_error` | `region_id` | 17 |
| `agg_courier_performance` | `courier_id` | 203 |
| `ml_metrics` | `model` / `cohort` | 8 |
| `ml_feature_importance` | `feature` | 10 |
| `eta_prediction_sample` | `order_id` | 3.000 |
| `eta_safe_metrics` | `seed` | 3 |
| `agg_region_hourly` | `region_id` / `accept_hour` | 267 |
| `pipeline_run_info` | `pipeline_run_id` | 1 |
| `agg_daily_balance` | `date_key` | 189 |
| `agg_duration` | `bucket` | 8 |
| `agg_scd2` | `pipeline_run_id` | 1 |
| `agg_sensitivity` | `cohort` | 2 |

## Kiểm tra độc lập

- Schema, 17 cột và SHA-256 nguồn khớp. 206.431 mã đơn duy nhất, 369 dòng thời lượng bằng 0, 206.062 đơn dương. Có 2.987 đơn giao qua ngày và 2.650 đơn trên 24 giờ.
- CSV và MySQL khớp số dư cả 189 ngày. Ngày 13/09 có 12 + 971 − 965 = 18 đơn cuối ngày. Trung vị 208 phút, P90 toàn kỳ 497 phút. Ngưỡng theo dõi 485 phút lấy từ P90 xấp xỉ của tập fit Spark. Có 22.222 đơn vượt ngưỡng.
- Vùng 111 dẫn đầu về số vượt, với 2.858 đơn. Vùng 146 dẫn đầu về tỷ lệ với 2.253/2.710 đơn. Tại vùng 111, nhóm 06 giờ có 17/231 đơn vượt và nhóm 10 giờ có 1.636/19.224 đơn vượt. Hai nhóm này ở vùng 115 lần lượt có 136/349 và 306/2.682 đơn vượt.
- Lịch sử của 203 shipper có 226 phiên bản. Gán ngược vùng mới nhất làm thay đổi vùng lịch sử của 1.981 đơn. Vùng của đơn khác vùng chính tại ngày nhận ở 171 đơn.
- Replay có 412.862 mã sự kiện và 206.431 mã đơn duy nhất. So khớp 15 trường với cách tính batch, gồm cả nhóm bị loại khi tính thời lượng. Sau lần dừng giả lập trước khi xác nhận checkpoint, phát lại đơn 1213589 cho kết quả đã giao sau 101 phút. Chạy thêm ở cùng mốc cần xử lý 0 lô.

## Kiểm thử và giao diện

| Phép thử | Kết quả |
|---|---|
| Compose, build, khởi động lại | Năm dịch vụ healthy, MinIO Init thoát mã 0. Đã mở được flow và thư mục `_delta_log` |
| pytest ngoài nhóm tích hợp | 55 đạt, 0 lỗi, 0 bỏ qua. Có 3 cảnh báo NumPy về mẫu trống trong ca thử mô hình |
| pytest tích hợp | 10 đạt, 0 lỗi, 0 bỏ qua. Có 172 cảnh báo từ PySpark về `distutils` |
| [Notebook 00–06](../notebooks/README.md) | Lần lượt 2, 2, 3, 3, 3, 2, 3 ô mã thành công. Tổng cộng 18 ô. Notebook 06 dùng model huấn luyện mới |
| Microsoft Edge | Mở đủ sáu thẻ Streamlit, đổi vùng 111 và 115, kiểm tra mã lượt chạy, trang Prefect và MinIO. Đọc lại sáu thẻ sau khi mở lại Docker |

Lượt Prefect `72dda30f-bd70-4de8-ad5e-ec46458bde3c` dừng có chủ ý khi ghi Serving trong kiểm thử tích hợp. Kiểm thử dùng bảng riêng để xác nhận cơ chế chặn đọc và chạy lại sau lỗi. MySQL vẫn ghi từng bảng riêng. Dashboard chỉ hiển thị bộ bảng có cùng mã của lượt hoàn tất mới nhất.

## Đối chiếu Bảng 4.8

[Quy tắc thời gian và cách ghép nhãn](eta/training_data_lineage.md) · [Mã đối chiếu](../scripts/checks/doi_chieu_lr.py)

Cỡ mẫu lần lượt là 133.147 đơn huấn luyện, 8.802 đơn chọn điểm dừng, 8.656 đơn hiệu chỉnh khoảng. Trong 12.519 ứng viên từ ngày 13 đến hết 24/09/2022, 12.504 đơn có nhãn dương chung cho ba phương pháp. Với 21 đặc trưng và hệ số chặn, ma trận hồi quy NumPy có hạng 22.

| Phương pháp | MAE (phút) | ACC@30 |
|---|---:|---:|
| Trung vị vùng và khung bốn giờ | 136,67 | 16,26% |
| Hồi quy tuyến tính NumPy | 117,08 | 18,24% |
| LightGBM P50 | 94,85 | 32,56% |

Sau khi sắp thứ tự các phân vị, 188 dự báo trên tập chấm khác đầu ra thô của bộ cây 0,5. Hai lần huấn luyện TLCN có cùng checksum model, dự báo và tóm tắt. Checksum model khác bản khóa v3.1.0. Đối chiếu trực tiếp với bản khóa cho thấy cùng mã, thời điểm, nhãn, dự báo trung vị vùng–giờ và các dự báo P10/P50/P90 trên 12.519 ứng viên.

| Tệp | SHA-256 của đợt TLCN |
|---|---|
| `delivery_yt.csv` | `aa5bca7fdaa8c89d4ab50a2ed2b94fb09f608acc49fc1108a1a612e9c0f5a7ad` |
| `eta_model.json` | `93d8fe1845dc2efda57ae80cca73fa253c81c0af98df97d4af5e0bc2e8f41867` |
| `predictions.csv` | `9a54704e8729141ffd6f27ea25066e163371442b38ffb7c850cd754f1f470d16` |
| `summary.json` | `fd80d04bf58b1bbcdb98100da5138f2a47e2a28c4739267f763ed503c05d533c` |

Protocol B lấy tối đa 12 đơn dương mỗi shipper mỗi ngày. MAE trung bình ba seed 42, 43 và 44 là 107,62 phút trên 7.610 đơn mỗi seed. Spark LR chấm 36.625 đơn với MAE 125,79 phút. Không dùng hai con số này để so trực tiếp với Bảng 4.8. Tập phát triển đã được xem khi thiết kế. Dữ liệu thiếu giờ hẹn và thông tin về ca làm nên không đủ để kết luận vi phạm SLA hay nguyên nhân.

## Những lỗi đã xử lý

| Vấn đề và nguyên nhân | Sửa và kiểm chứng |
|---|---|
| Prefect không ghi được cơ sở dữ liệu trong volume mới do thư mục gắn vào thuộc về root | Tạo thư mục khi build với tài khoản chạy Prefect, kiểm tra quyền ghi của `jovyan` và đọc lại các lượt đã lưu sau khi khởi động |
| Python chạy trực tiếp trong image thiếu PySpark vì đường dẫn trước đây chỉ đặt trong Compose | Chuyển cùng đường dẫn Spark và Py4J vào image. Kiểm tra lại schema, mã, notebook và lệnh `python -m pipeline.flow --help` trên mã lấy từ Git |
| Dashboard cũ phụ thuộc bảng của Protocol P và ước tính số vượt từ tỷ lệ đã làm tròn | Đọc các bảng hiện hành và dùng số đếm nguyên. Đối chiếu khung 10 giờ trên CSV, MySQL và Streamlit được 6.406 đơn |
| Kiểu dữ liệu mã đơn trong pandas khác nhau khi đối chiếu | Dùng chuỗi từ lúc đọc, so tập mã duy nhất rồi kiểm thời điểm, nhãn và dự báo. Thử riêng mã có số 0 ở đầu, mã trùng và thời gian sai |
| Lần đầu chạy pytest ngoài nhóm tích hợp có một lỗi do thiếu biến lưu chẩn đoán khi tách mã thử nghiệm | Khởi tạo và thu thập kết quả từng biến thể trong kiểm thử hồi quy. Chạy lại toàn bộ nhóm, 55 ca đạt |

## Môi trường và cách lưu bằng chứng

Docker Engine 29.9.2, Compose 5.6.1, MinIO RELEASE.2025-09-07T16-13-09Z và MySQL 8.4.13. JupyterLab 4.2.5 dùng Python 3.11.10, Spark 3.5.3, Delta 3.3.2, Prefect 3.9.8, pandas 2.0.3, NumPy 1.26.4, LightGBM 4.7.0, scikit-learn 1.5.2 và pytest 8.4.2. Dashboard dùng Python 3.11.18, Streamlit 1.68.0, Plotly 7.2.0 và pandas 3.1.2.

Thư mục `reports/tlcn-runs/` trên máy nghiệm thu giữ bản ghi theo lượt, JUnit XML, ảnh thật, model và notebook đã chạy. Thư mục được loại khỏi Git. Các phiên bản thư viện trên mô tả môi trường đã kiểm tra. Một số phụ thuộc cho phép khoảng phiên bản nên lần build mới có thể khác. Bản kiểm chứng dùng một máy, một tiến trình ghi batch và dữ liệu lịch sử.
