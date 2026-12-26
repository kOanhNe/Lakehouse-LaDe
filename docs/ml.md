# Dự báo thời lượng từ khi nhận đơn

Mục tiêu là so sánh dự báo số phút từ lúc nhận tới lúc giao trên các cửa sổ lịch sử Yantai. Mỗi lượt nhận có một dòng trạng thái. Tập chấm gồm các lượt nhận có nhãn dương, kể cả khi giao sau ngày kết thúc cửa sổ. Tất cả các kỳ đã được khảo sát. Kết quả chưa chứng minh khả năng tổng quát hóa sang tháng mới, tác động vận hành hoặc tuân thủ SLA.

## Chạy lại từ CSV

Batch mặc định huấn luyện F3 từ Bronze. Phần dưới chạy độc lập trên cùng CSV để mở rộng thí nghiệm. Dùng Python 3.11, PowerShell và thư mục gốc của repo. Mỗi lần dùng thư mục đích mới để bảo toàn lần cũ.

~~~powershell
uv venv --python 3.11
uv pip install -r requirements.txt
$env:PYTHONPATH = "src;."
$env:OPENBLAS_NUM_THREADS = "1"
$env:OMP_NUM_THREADS = "1"
$run = "runs/eta-" + (Get-Date -Format yyyyMMdd-HHmmss)
.venv/Scripts/python.exe -m scripts.ml_run --output $run --ablate
.venv/Scripts/python.exe -m scripts.ml_verify --output $run
.venv/Scripts/python.exe -m scripts.ml_charts --output $run --shap
.venv/Scripts/python.exe -m pytest tests/test_ml_eta.py -q
~~~

Để kiểm tra riêng F3, thêm `--folds F3` và bỏ `--ablate` ở lệnh huấn luyện, thêm `--folders F3` ở lệnh kiểm. Để bổ sung các kỳ còn thiếu sau khi đã xong F3, giữ `$run` rồi chạy `.venv/Scripts/python.exe -m scripts.ml_run --output $run --folds F1 F2 F4 --ablate`. Trình huấn luyện từ chối thư mục kỳ đã có tệp. Nếu một kỳ bị gián đoạn, giữ bản dở riêng rồi chạy lại kỳ đó trong thư mục trống. Script kiểm độc lập sinh `pooled.csv` và `ablation.csv` ở chế độ tạo mới khi có đủ kỳ.

`config/eta.yaml` ghi SHA-256 nguồn, mốc thời gian, thứ tự đặc trưng, seed và ngân sách tìm kiếm. Toàn bộ đường chạy sử dụng nguồn `data/delivery_yt.csv` cùng mã và cấu hình trong repo. Giữ thứ tự gốc của CSV khi chuyển Bronze sang pandas để các thuật toán sử dụng cùng thứ tự mẫu. Hai cách nạp dùng chung `parse_lade_frame` và `build_acceptance_spine`.

## Quy tắc thời gian

Giờ địa phương Yantai năm 2022. Mỗi dòng có giờ nhận và mã nhân viên hợp lệ được xét một lần theo `order_id`. Trước mốc chấm T, tập fit nhận trước T−14 ngày, validation nhận trong [T−14, T−7), hiệu chỉnh trong [T−7, T). Ba tập này đều yêu cầu thời lượng dương và giờ giao **nhỏ hơn** biên kết thúc tương ứng. Dự báo toàn bộ lượt nhận trong [T, T+12 ngày), chỉ ghép nhãn để chấm sau khi đã dự báo. Đơn 0 phút vẫn đóng số dư hàng đợi khi sự kiện có trước thời điểm truy vấn.

| Kỳ | Fit trước | Validation | Hiệu chỉnh | Ngày nhận chấm, tính cả hai đầu |
|---|---|---|---|---|
| F1 | 01/07 | 01–07/07 | 08–14/07 | 15–26/07 |
| F2 | 01/08 | 01–07/08 | 08–14/08 | 15–26/08 |
| F3 | 30/08 | 30/08–05/09 | 06–12/09 | 13–24/09 |
| F4 | 01/10 | 01–07/10 | 08–14/10 | 15–26/10 |

Tập fit mở rộng theo thời gian. Một đơn đã chấm có thể thành lịch sử hợp lệ ở kỳ sau. Các kỳ có thể dùng chung nhân viên. Chỉ số gộp được tính lại trên sai số từng đơn, không bình quân bốn MAE. Bộ thử mở rộng huấn luyện lại từng kỳ với seed 42. Độ ổn định ở đây thể hiện qua các kỳ, chưa đo biến thiên theo nhiều seed.

## Nguồn của 21 đặc trưng

Gọi t là giờ nhận hiện tại, D là các giao dịch có thời lượng dương đã giao trước t. Các dấu thời gian bằng t bị loại khỏi lịch sử nhận và giao. Giao đồng thời trong quá khứ được sắp theo mã đơn dạng chuỗi để chọn giao cuối. Cửa sổ ngày trượt tính theo giờ giao, đóng trái và mở phải. Các mã vùng và loại AOI được đưa vào dưới dạng số. Điều này có thể gây giả định tuyến tính về thứ tự mã trong hồi quy.

| Thứ tự | Cột | Nguồn và quy tắc |
|---|---|---|
| 1 | pending_order_count | Số nhận trước t của nhân viên trừ số đã đóng trước t, kể cả đơn 0 phút |
| 2–3 | completed_order_count, courier_avg_min | Số lần và thời lượng trung bình của D cùng nhân viên |
| 4 | distance_to_last_delivery_km | Haversine từ đích của lần D cuối của nhân viên đến đích hiện tại |
| 5–8 | candidate_lat, candidate_lng, candidate_aoi_type, candidate_region_id | Tọa độ đích, loại AOI và vùng ghi trên đơn |
| 9 | accept_hour | Giờ nhận cộng phút/60 |
| 10–11 | aoi_past_avg_min, aoi_past_count | Trung bình và số lần D cùng AOI |
| 12 | accept_to_stop_km | Haversine từ GPS nhận đến đích nếu tọa độ hợp lệ và GPS được ghi muộn nhất tại t |
| 13–14 | courier_accepted_today, courier_delivered_today | Số nhận trước t và số D của nhân viên từ đầu ngày |
| 15 | courier_idle_min | Số phút từ lần D cuối của nhân viên, có thể qua ngày |
| 16–17 | aoi_recent_count, aoi_recent_avg_min | Số và trung bình D cùng AOI trong 28 ngày |
| 18–19 | region_hour_recent_count, region_hour_recent_avg_min | Số và trung bình D cùng vùng đơn và giờ nguyên lúc nhận trong 28 ngày |
| 20 | courier_recent_avg_min | Trung bình D của nhân viên trong 7 ngày |
| 21 | courier_recent_gap_avg_min | Trung bình chênh phút giữa hai D liên tiếp cùng ngày của nhân viên, giao sau thuộc 7 ngày vừa qua |

Giả định các trường mô tả đơn có sẵn lúc nhận và sự kiện lịch sử được ghi nhận kịp thời. CSV không có giờ hệ thống tiếp nhận. Các khoảng cách là khoảng cách địa lý. Không dùng phân vùng SCD2 suy ra cuối ngày, GPS khi giao hay thời lượng của chính đơn làm đầu vào. Mọi ma trận học và suy luận lấy đúng thứ tự trên, ép về float64 và điền thiếu bằng trung vị riêng từng cột **chỉ trên tập fit**. Thiếu GPS hoặc chưa có lịch sử tạo giá trị khuyết ở cột khoảng cách, trung bình liên quan. Số lần quan sát bằng 0 khi chưa có lịch sử. Dự báo âm được chặn về 0.

## So sánh và chọn cấu hình

- Nhóm A gồm trung vị theo vùng đơn × khung 4 giờ (ít hơn 30 mẫu dùng trung vị chung của fit), Linear Regression qua bình phương tối thiểu có hệ số chặn, Random Forest Regressor và LightGBM Regression. Ba thuật toán ML tối ưu sai số bình phương trong nhóm này. Báo cáo lưu hạng ma trận thiết kế và số điều kiện theo giá trị kỳ dị. Tránh diễn giải hệ số như tác động nhân quả.
- Nhóm B dùng lại LightGBM Regression và đối chiếu với LightGBM P50 trực tiếp cùng P50 sau khi chặn âm rồi sắp bộ P10/P50/P90. L2 được chọn tham số riêng. Vì vậy chênh lệch L2 với P50 còn chịu ảnh hưởng của cấu hình. Chênh lệch hai P50 đo trực tiếp ảnh hưởng của sắp xếp.
- `ParameterSampler` lấy mẫu không hoàn lại với seed 42. Khảo sát 3 cấu hình rừng, mỗi cấu hình 32 cây, và 10 cấu hình LightGBM L2. Rừng dùng toàn bộ tập fit cho phép bootstrap theo thiết lập mặc định, tối đa hai luồng, hạ xuống một khi RAM khả dụng không quá 2 GiB. Giới hạn số cây và số lượt thử để phù hợp máy trình diễn. Tất cả tham số thử nằm trong `trials.json`. Chọn theo MAE validation nhỏ nhất, ưu tiên ACC@30 cao hơn khi bằng điểm rồi theo thứ tự lượt thử.
- L2 dừng sớm theo L1 validation. Ba mô hình phân vị theo thiết kế lịch sử, tối đa 2.000 cây mỗi mô hình, dừng sớm sau 100 vòng theo mất mát phân vị trên validation. Chọn dự báo điểm theo MAE validation, sau đó ACC@30 và tên cấu hình nếu vẫn bằng điểm. Cố định trước khi đọc nhãn hiệu chỉnh và nhãn chấm. Chức năng dự báo khoảng luôn dùng ba phân vị. Phân biệt người thắng trên validation với thứ hạng hồi cứu trên F3 và các kỳ khác.
- Với bộ sắp xếp L, M, U, tính phân vị thực nghiệm thứ ⌈0,8(n+1)⌉ của max(L−y, y−U) trên tập hiệu chỉnh làm độ lệch d. Cận dưới là min(M, max(0, L−d)), cận trên là max(M, U+d). Độ phủ là tỷ lệ nhãn rơi trong hai cận kể cả biên. Báo cáo tỷ lệ giao cắt trước và sau khi sắp xếp trên tập có nhãn. Mức danh nghĩa 80% có thể khác độ phủ đo được.
- Kiểm tra 4/6/21 cột trên F3 giữ nguyên ba phân vị. Bốn cột gồm giờ nhận, vùng, loại AOI và khoảng cách GPS nhận đến đích. Sáu cột bổ sung số đơn đang chờ và lịch sử trung bình của nhân viên. Chỉ có thể diễn giải sự thay đổi chung của hai cột mới.

## Đọc kết quả

Mỗi thư mục kỳ lưu `summary.json` với mã thí nghiệm, số dòng từng tập, SHA-256 mã và cấu hình, dấu vân tay tập huấn luyện, phiên bản môi trường, thông số hiệu chỉnh, thời gian và SHA-256 tệp mô hình. `state.csv` chứa khóa và đặc trưng tại lúc nhận. `predictions.csv` có một dòng cho mỗi cấu hình và mỗi lượt nhận, kể cả lượt không đủ điều kiện chấm. `quantiles.csv` lưu ba đầu ra gốc. `metrics.csv` ghi MAE, RMSE, trung vị sai số tuyệt đối, ACC@30 và ACC@60 (sai số tuyệt đối ≤ ngưỡng phút). `slices.csv` tách theo vùng, giờ nhận, giao qua ngày, thời lượng trên 24 giờ.

Thời gian huấn luyện trong `metrics.csv` tính cho lần fit được chọn, chưa bao gồm các lượt tìm kiếm khác. P50 sau xử lý gồm ba lần fit và hiệu chỉnh. Thời gian suy luận đo một lượt dự báo trên ma trận tất cả ứng viên đã điền thiếu trong bộ nhớ. Peak RSS lấy mẫu tiến trình khoảng 25 ms/lần, gồm dữ liệu dùng chung, có thể bỏ lỡ đỉnh ngắn. Kích thước mô hình tính theo byte của tệp tham số riêng, chưa gồm metadata chung. Các số đo chi phí phụ thuộc tải máy. `importance.csv` dùng mức giảm bất thuần chuẩn hóa của rừng và tổng gain của LightGBM, cột quantile phản ánh riêng bộ học P50. Không so sánh trực tiếp thang đo giữa các thuật toán.

`scripts.ml_verify` không nhập mã huấn luyện. Script đọc lại CSV, kiểm khóa, thời điểm, nhãn, dự đoán, MAE, RMSE, trung vị, ACC, độ phủ, độ rộng và giao cắt. `scripts.ml_charts --shap` dùng TreeSHAP có sẵn trong LightGBM L2 trên tối đa 1.000 ứng viên F3 lấy mẫu với seed 42 và kiểm tổng đóng góp bằng dự báo trước chặn âm. Đóng góp mô tả hành vi mô hình. Dùng `eta.experiment.infer` trên thư mục đã xác thực để so sánh mô hình mới nạp với dự báo lúc huấn luyện. Không cần nạp pickle.
