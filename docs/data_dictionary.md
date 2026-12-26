# Từ điển dữ liệu TLCN · LaDe-D Yên Đài

Tài liệu này mô tả hợp đồng đọc của TLCN trong `dashboard/delta_reader.py`. Một lần công bố có 24 bảng Delta, gồm 3 bảng phân loại dữ liệu, 5 chiều, 1 Fact, 10 bảng tổng hợp, 1 bảng mốc sự kiện và 4 bảng ETA. Các đường dẫn mã bên dưới tính từ gốc kho TLCN. Phải đối chiếu `tables.<tên>.schema` trong manifest của chính lượt cần đọc nếu cần tên và kiểu vật lý chính xác.

**Cách tra một đơn.** Chọn một `run_id`. Dùng `order_id` dạng chuỗi để tìm tại `bronze`, sau đó kiểm đúng một nhánh `silver` hoặc `rejected`. Chỉ các đơn Silver có hàng trong `fact`. Với đơn có dự báo, tra thêm `state` và `predictions` bằng cùng mã đơn và cấu hình. Khả năng dự báo được xét tại thời điểm nhận. Khả năng chấm sai số phụ thuộc nhãn sau giao.

## 1. CSV và Bronze

Đầu vào duy nhất về dữ liệu là `data/delivery_yt.csv`. SHA-256 đăng ký tại `config/source.sha256`. CSV theo đúng thứ tự 17 trường trong `src/lakehouse/config.py`. Spark đọc dạng chuỗi, kể cả mã có số 0 đầu. Khóa `order_id` trống hoặc trùng làm dừng xử lý. Đây là quy tắc từ chối xung đột, chưa có chính sách tự chọn một bản trùng.

| STT | Trường gốc | Kiểu và ý nghĩa sau khi chuẩn hóa |
|---:|---|---|
| 1 | `order_id` | Chuỗi, một mã cho một đơn. Khóa đối soát từ CSV đến Fact |
| 2 | `region_id` | Số nguyên 64 bit, vùng của đơn |
| 3 | `city` | Chuỗi, mã hoặc tên thành phố trong nguồn |
| 4 | `courier_id` | Số nguyên 64 bit, định danh nhân viên giao hàng |
| 5–6 | `lng`, `lat` | Số thực, kinh độ và vĩ độ điểm đích, đơn vị độ. Giả định biết đích khi nhận |
| 7–8 | `aoi_id`, `aoi_type` | Số nguyên 64 bit, mã và loại khu vực đích (AOI). Mã loại chỉ có ý nghĩa phân loại |
| 9 | `accept_time` | Chuỗi thời gian nhận. Tạo `accept_ts` |
| 10–12 | `accept_gps_time`, `accept_gps_lng`, `accept_gps_lat` | Thời gian ghi nhận GPS, kinh độ và vĩ độ lúc nhận. Hai tọa độ chuyển thành số thực |
| 13 | `delivery_time` | Chuỗi thời gian hoàn tất. Tạo `delivery_ts` |
| 14–16 | `delivery_gps_time`, `delivery_gps_lng`, `delivery_gps_lat` | Thời gian ghi nhận GPS, kinh độ và vĩ độ khi giao. Phục vụ kiểm tra sau giao |
| 17 | `ds` | Chuỗi ngày nguồn. Khi phân tích ETA, bổ sung số 0 ở đầu để đọc dạng MMDD. Hai khóa ngày của Fact lấy từ mốc sự kiện |

Các thời gian nguồn dạng `MM-dd HH:mm:ss` được ghép với năm 2022, theo giờ địa phương `Asia/Shanghai`. Mốc ghi nhận kỹ thuật như `ingested_at` được tạo theo UTC. Bronze bổ sung `source_file`, `source_sha256`, `ingested_at`, `run_id`. Tệp nguồn lưu riêng theo địa chỉ `raw/<sha256>/delivery_yt.csv` trong MinIO.

## 2. Silver và Rejected

`src/lakehouse/etl.py` và `src/lakehouse/common.py` chia Bronze theo từng mã đơn. Silver giữ dòng có hai mốc hợp lệ và số phút dương. Rejected lưu cả dòng và lý do. Hai tập phải rời nhau và khi hợp lại phải trùng toàn bộ khóa Bronze.

| Trường | Kiểu, đơn vị | Quy tắc |
|---|---|---|
| `accept_ts`, `delivery_ts` | timestamp | Nhận và hoàn tất. Cần giữ đúng múi giờ khi chuyển sang pandas |
| `delivery_minutes` | số thực, phút | Hiệu giây giữa giờ giao và giờ nhận chia 60 |
| `day_gap` | số nguyên, ngày | Ngày giao trừ ngày nhận theo lịch địa phương. Qua nửa đêm có thể chỉ cách nhau vài phút |
| `distance_km`, `delivery_stop_distance_km` | số thực, km | Haversine từ điểm đích đến GPS nhận và GPS giao. Thiếu tọa độ hợp lệ trả về null. Khoảng cách đường chim bay |
| `q_invalid_timestamp`, `q_zero_duration`, `q_negative_duration` | cờ | Thiếu mốc sau khi đọc, số phút bằng 0 hoặc âm |
| `q_cross_day`, `q_duration_gt24h` | cờ | `day_gap > 0` và `delivery_minutes > 1440` được tính riêng |
| `q_accept_gps_invalid`, `q_delivery_gps_invalid` | cờ | GPS thiếu, vô hiệu, ngoài vĩ độ ±90°, kinh độ ±180° hoặc cặp (0, 0) |
| `q_accept_distance_gt50km`, `q_delivery_distance_gt50km` | cờ, có thể null | Khoảng cách tương ứng trên 50 km. Null khi thiếu khoảng cách |
| `eligible_duration`, `eligible_ml_distance` | cờ | Dòng có thời lượng hợp lệ. Cờ thứ hai yêu cầu thêm khoảng cách nhận và GPS nhận hợp lệ. Bộ ETA thực tế dựng từ Bronze và còn xét giờ ghi GPS |
| `reject_reason` | chuỗi, chỉ Rejected | `invalid_timestamp` được ưu tiên, kế đến `non_positive_duration`. Mã dự phòng `duration_not_eligible` cho nhánh còn lại |

[Đối soát CSV độc lập](../03_BENCHMARKS/semantics/summary.json) ghi nhận 206.431 dòng nguồn, 206.062 hợp lệ và 369 bị loại. Những con số này dùng kiểm tra hồi quy cho đúng tệp đã đăng ký. Chỉ tiêu tổng quát là kiểm tra khóa, phân hoạch, kiểu và ý nghĩa thời gian.

## 3. Fact và năm chiều

`fact` giữ một dòng trên mỗi đơn Silver, gồm dữ liệu chuẩn hóa, ngày nhận `order_date`, vùng hoạt động suy ra `courier_region_id` cùng sáu khóa ngoại. Trong một snapshot, mỗi khóa phải khớp đúng một bản ghi ở chiều đích. `pipeline/verify.py` đối chiếu các quan hệ với dữ liệu tính từ CSV.

| Bảng | Đơn vị mỗi dòng, khóa | Thuộc tính và quan hệ với Fact |
|---|---|---|
| `dim_region` | Một vùng, `region_sk` | `region_id`, tâm `centroid_lat/lng`, hộp bao `min_lat/lng`, `max_lat/lng`, số AOI quan sát `distinct_aoi_observed`. Chỉ các tọa độ đích hợp lệ đóng góp thống kê địa lý |
| `dim_aoi` | Một AOI, `aoi_sk` | `aoi_id`, `aoi_type`, tâm quan sát. Nếu một AOI có nhiều loại thì dừng. Fact nối vùng riêng vì một AOI có thể xuất hiện ở nhiều vùng |
| `dim_courier` | Một phiên bản vùng của một nhân viên, `courier_sk` | `courier_id`, `region_id`, `effective_date`, `end_date`, `is_active`. Nối cùng người khi ngày nhận nằm trong [ngày hiệu lực, ngày kết thúc) |
| `dim_date` | Một ngày liên tục trong toàn khoảng nhận và giao, `date_key` dạng số YYYYMMDD | `full_date`, `year`, `month`, `day`, `week_of_year`, `day_of_week` (thứ Hai = 1), `day_name`, `is_weekend`. Fact nối hai lần qua `accept_date_key` và `delivery_date_key` |
| `dim_hour` | Một giờ nguyên, `hour_key` 0–23 | Fact nối bằng `accept_hour_key`. `part_of_day` chia Sáng 6–10, Trưa 11–13, Chiều 14–17, Tối 18–21, Đêm 22–5 |

Hai khóa thay thế vùng và AOI là số thứ tự theo mã tăng dần trong snapshot. Khóa phiên bản nhân viên là `xxhash64(courier_id, effective_date)` và được kiểm tính duy nhất. Để đối chiếu nhiều snapshot cần dùng khóa nghiệp vụ, ngày hiệu lực cùng định danh phiên dữ liệu.

**Quy tắc SCD Type 2.** Đếm đơn theo người, ngày nhận và vùng. Chọn vùng có nhiều đơn nhất, hòa thì chọn mã nhỏ hơn. Chỉ mở phiên bản khi vùng đổi. Phiên cuối có ngày kết thúc quy ước 9999-12-31. Khoảng không có đơn không tạo thay đổi mới. Vùng đại diện tổng hợp cả ngày chỉ dùng phân tích hồi cứu. [Thí nghiệm SCD2](../03_BENCHMARKS/SCD2/summary.json) phân biệt 1.981 đơn đổi nhóm khi áp vùng mới nhất cho quá khứ với 171 đơn có vùng giao khác vùng hoạt động suy ra tại ngày nhận.

## 4. Mười bảng Gold

Nguồn định nghĩa nằm tại `src/lakehouse/gold.py`. Các bảng có trường `total_orders` đếm đơn trong nhóm, `over_threshold` đếm thời lượng **lớn hơn** 485 phút, `late_rate` là tỷ phần từ 0 đến 1 của hai số đó. Tên kỹ thuật này chỉ biểu thị vượt mốc nghiên cứu. CSV thiếu hạn giao cam kết để đánh giá SLA. Khi gộp nhóm phải chia tổng số vượt cho tổng số đơn.

| Bảng | Đơn vị, khóa nhóm | Thước đo chính |
|---|---|---|
| `agg_overview` | Toàn bộ Fact | Số đơn, nhân viên, vùng, trung bình, trung vị, P90, số và tỷ lệ vượt ngưỡng, tỷ lệ trên 24 giờ |
| `agg_region_daily` | `region_id`, `order_date` | Số đơn, nhân viên hoạt động, khoảng cách trung bình, thời lượng trung bình và trung vị, số và tỷ lệ vượt |
| `agg_hourly` | `accept_hour` nguyên | Số đơn, thời lượng trung bình và trung vị, số và tỷ lệ vượt |
| `agg_region_summary` | `region_id` của đơn | Số đơn và nhân viên, thời lượng trung bình, trung vị, P90, vượt mốc, `over_24h`, `over_24h_rate`, `median_up_to_24h` |
| `agg_courier_performance` | `courier_id` | Số đơn, khoảng cách trung bình, thời lượng trung bình, trung vị, tối đa, vượt mốc, `late_threshold_min`, `main_region_id` là vùng nhiều đơn nhất toàn kỳ, hòa chọn mã nhỏ |
| `agg_region_hourly` | `region_id`, `accept_hour` nguyên | Số đơn, trung vị thời lượng, số và tỷ lệ vượt |
| `agg_daily_balance` | `date_key`, `full_date` | `opening` đầu ngày, `accepted` nhận, `delivered` giao và `closing` cuối ngày. Ngày trống nhận hoặc giao có số phát sinh tương ứng bằng 0 |
| `agg_duration` | `bucket` từ 1 đến 8 | Số đơn theo các khoảng phút mở trái, đóng phải với biên 0, 60, 120, 240, 360, 480, 720, 1.440 và +∞ |
| `agg_scd2` | Toàn bộ Fact | `couriers`, `versions`, `reassigned`, `order_vs_history` và `total_orders` |
| `agg_sensitivity` | `cohort` bằng `all` hoặc `up_to_24h` | Số đơn, `mean_min`, `median_min`, `p90_min`, số vượt mốc và số qua ngày. Hai tập có chồng lấn, không cộng với nhau |

`closing = opening + accepted − delivered`. Số cuối ngày D còn có thể kiểm trực tiếp bằng số đơn có ngày nhận ≤ D và ngày giao > D. Số đầu ngày đầu tiên bằng 0 trong phạm vi CSV. Tồn là số tại một thời điểm nên cộng tồn nhiều ngày sẽ đếm lặp đơn. [Đối chứng theo ngày](../03_BENCHMARKS/Date_Dimension/days.csv) và [độ nhạy ngưỡng](../03_BENCHMARKS/Threshold_Sensitivity/thresholds.csv) là đầu ra thí nghiệm riêng.

Khi truy ngược một nhóm, dùng `fact` trong cùng phiên và lọc đúng khóa. Ví dụ, nhóm ngày nhận và vùng cần lọc đồng thời `order_date`, `region_id` và nếu cần thêm `delivery_minutes > 485`. Các bảng tổng hợp không lưu danh sách mã đơn. Trung vị và P90 khi đổi phạm vi phải tính lại trên tập đơn tương ứng.

## 5. Lịch sử ETA và 21 đặc trưng

`replay` có một dòng trên mỗi đơn Bronze. Bảng lưu `order_id`, `region_id`, `courier_id`, `aoi_id`, `aoi_type`, hai chuỗi thời gian gốc và hai mốc đã đọc. Đây là các mốc để kiểm tra lịch sử. Bước huấn luyện nạp 17 trường Bronze theo thứ tự mã trong CSV và dựng lại lịch sử bằng `src/eta/dataset.py` cùng `src/eta/features.py`. Replay gia tăng với checkpoint thuộc kho KLTN.

`state` giữ một dòng trên mỗi ứng viên F3, gồm `order_id`, `query_ts` (mốc nhận), `courier_id` và 21 cột dưới đây. Ký hiệu **t** là mốc nhận, **D** là tập đơn có thời lượng dương đã giao trước t. Lịch sử trượt k ngày theo mốc giao trong [t − k ngày, t). Các sự kiện nhận hoặc giao đồng thời tại t không đi vào lịch sử. Tọa độ điểm đến dùng theo giả định trong `config/schema.yaml`.

| Vị trí | Tên biến theo `config/eta.yaml` | Đơn vị, cách tạo |
|---:|---|---|
| 1 | `pending_order_count` | Số lượt nhận của người giao trước t trừ số lượt đã đóng trước t. Đơn 0 phút vẫn đóng hàng chờ |
| 2 | `completed_order_count` | Số đơn D cùng nhân viên |
| 3 | `courier_avg_min` | Trung bình số phút của D cùng nhân viên |
| 4 | `distance_to_last_delivery_km` | Km giữa điểm đích hiện tại và điểm đích của đơn D gần nhất cùng nhân viên. Hòa giờ giao thì sắp mã đơn dạng chuỗi để lấy dòng cuối |
| 5 | `candidate_lat` | Vĩ độ điểm đến của đơn, độ |
| 6 | `candidate_lng` | Kinh độ điểm đến của đơn, độ |
| 7 | `candidate_aoi_type` | Mã loại AOI của đơn |
| 8 | `candidate_region_id` | Mã vùng của đơn. Không dùng vùng trội SCD2 tính cả ngày |
| 9 | `accept_hour` | Giờ nhận cộng phút chia 60. Khác với giờ nguyên của Gold |
| 10 | `aoi_past_avg_min` | Số phút trung bình của D tại cùng AOI |
| 11 | `aoi_past_count` | Số đơn D tại cùng AOI |
| 12 | `accept_to_stop_km` | Km từ GPS nhận đến đích. Cần hai cặp tọa độ hợp lệ và mốc ghi GPS không muộn hơn t |
| 13 | `courier_accepted_today` | Số lượt nhận của cùng nhân viên từ đầu ngày đến trước t |
| 14 | `courier_delivered_today` | Số đơn D cùng nhân viên giao từ đầu ngày đến trước t |
| 15 | `courier_idle_min` | Phút từ lần giao D gần nhất của người giao đến t. Có thể đang xử lý tác vụ khác |
| 16 | `aoi_recent_count` | Số đơn D cùng AOI trong 28 ngày |
| 17 | `aoi_recent_avg_min` | Số phút trung bình của D cùng AOI trong 28 ngày |
| 18 | `region_hour_recent_count` | Số đơn D cùng vùng và cùng giờ nhận nguyên trong 28 ngày |
| 19 | `region_hour_recent_avg_min` | Số phút trung bình của nhóm ở vị trí 18 |
| 20 | `courier_recent_avg_min` | Số phút trung bình của D cùng nhân viên trong 7 ngày |
| 21 | `courier_recent_gap_avg_min` | Khoảng cách thời gian trung bình giữa hai lần giao D kế tiếp trong cùng ngày giao của nhân viên, tính theo lần giao sau trong 7 ngày. Bỏ khoảng trống đầu ngày |

Khi không có lịch sử, số đếm bằng 0, trung bình chưa xác định và khoảng cách thiếu được giữ trống trước xử lý. Ma trận đầu vào dùng `float64` và trung vị từng cột học riêng từ tập fit. `candidate_aoi_type` và `candidate_region_id` là mã số. Hệ số của chúng trong hồi quy tuyến tính không có ý nghĩa thứ bậc địa lý tự nhiên.

## 6. Dự báo, chất lượng mô hình và chi phí

| Bảng | Khóa và ý nghĩa |
|---|---|
| `predictions` | Một hàng mỗi `experiment_id`, `fold`, `seed`, `configuration`, `order_id`. Ghi `algorithm`, `accept_ts`, `predicted_minutes`, `actual_minutes`, `absolute_error`, `evaluation_eligible`, `lower`, `upper` |
| `metrics` | Một hàng mỗi cấu hình, kỳ, seed và lần thực nghiệm. Cột `n` đếm đơn có nhãn dương. Tất cả chỉ số chất lượng tính trên tập này |
| `importance` | Một hàng mỗi cặp `configuration`, `feature` trong lần chạy. `importance` của Random Forest là mức giảm độ bất thuần chuẩn hóa. LightGBM dùng tổng gain, biến thể phân vị dùng cây P50. Không so trực tiếp trị tuyệt đối giữa hai thang đo |

Bốn bảng `state`, `predictions`, `metrics`, `importance` thêm `run_id`, `model_sha256` là hash của **summary.json** và `scope` bằng `historical_development`. `summary.json` chứa hash riêng từng tệp mô hình. Truy vết phiên bản cần cả mã lượt chạy, mã thực nghiệm lẫn cấu hình.

| Cấu hình | Ý nghĩa |
|---|---|
| `median` | Trung vị lịch sử theo vùng và nhóm 4 giờ nhận. Nhóm dưới 30 mẫu fit dùng trung vị toàn tập fit |
| `linear` | Hồi quy tuyến tính bình phương tối thiểu có hệ số chặn |
| `forest` | Random Forest Regressor |
| `lightgbm` | LightGBM Regression với mục tiêu bình phương sai số |
| `quantile_raw` | Đầu ra P50 riêng đã chặn âm ở 0. Các giá trị trước chặn nằm trong `quantiles.csv` của thực nghiệm |
| `quantile` | Giá trị giữa sau chặn âm, sắp thứ tự ba dự báo P10/P50/P90. Hai biên `lower`, `upper` tính bằng phút sau hiệu chỉnh trên tập riêng, mục tiêu bao phủ 80% |

**Quy tắc F3.** Học trên đơn nhận và giao trước 30/08/2022. Chọn cấu hình theo lượt nhận từ 30/08 đến 05/09 và có nhãn trước 06/09. Hiệu chỉnh trên lượt nhận từ 06/09 đến 12/09 và có nhãn trước 13/09. Dự báo lượt nhận từ 13/09 đến hết 24/09 rồi ghép nhãn dương, kể cả nhãn xuất hiện sau cửa sổ. Đây là tập phát triển lịch sử. Các mốc cụ thể của những kỳ khác nằm trong `config/eta.yaml`.

**Đọc chỉ số.** Đặt e bằng sai số tuyệt đối theo phút. `mae` là trung bình e, `rmse` là căn bậc hai của trung bình e², `medae` là trung vị e. `acc30_pct`, `acc60_pct` là tỷ lệ phần trăm với e ≤ 30, e ≤ 60. `coverage_pct` tính tỷ lệ nhãn nằm giữa hai biên, kể cả biên. `width_min` là bề rộng trung bình theo phút. `crossing_raw_pct` đo tỷ lệ đơn có cặp phân vị liền kề bị đảo trước xử lý và `crossing_ordered_pct` đo lại sau sắp xếp.

`train_s` và `infer_s` là thời gian theo đồng hồ, tính bằng giây. Với cây được chọn qua khảo sát, thời gian huấn luyện trong `metrics` chỉ ghi lần fit đã chọn. Đọc thêm `trials.json` để biết chi phí các lần thử. `model_bytes` là tổng số byte các tệp mô hình tương ứng. `peak_rss_mb` thực tế dùng MiB (2²⁰ byte), lấy mẫu bộ nhớ thường trú của cả tiến trình khoảng 25 ms một lần. Phép đo bao gồm dữ liệu dùng chung và có thể bỏ sót đỉnh ngắn. Xem `src/eta/experiment.py`, `src/eta/artifacts.py`, `src/eta/intervals.py` và `scripts/ml_verify.py`.

## 7. Định danh và phạm vi kiểm tra

| Trường hoặc đường dẫn | Ý nghĩa khi đọc |
|---|---|
| `_manifest/latest.json` | Chỉ đến `run_id`, giữ SHA-256 của manifest và mã chuyển con trỏ `transition` |
| `_manifest/runs/<run_id>.json` | Manifest của một lượt. Reader kiểm `COMPLETED`, `checks.passed`, thời điểm kết thúc, tập bảng và mô hình theo hợp đồng |
| `attempt_id`, `prefect_run_id` | Mã vùng ghi thử và mã flow điều phối. Không dùng thay nhau |
| `snapshots/<attempt_id>/<bảng>` | Mỗi bảng có `uri`, `id` (UUID Delta), `version`, `schema`, `files` kèm hash, `rows`, `inputs`. Mỗi lượt tạo đường dẫn mới nên có thể cùng phiên bản Delta 0 |
| `models/<attempt_id>/` | Các tệp JSON, NPZ và LightGBM gắn cùng lần ghi thử. Xác minh hash trước khi suy luận |
| `git`, `sources`, `code_sha256` | Tham chiếu Git khi bootstrap, danh mục hash tệp và hash JSON chuẩn hóa của danh mục. Hàm `pipeline.publish.sources` lấy tệp .py, .yaml, .json, .sha256 dưới `src`, `dashboard`, `pipeline`, `config`. Gói mã nguồn đầy đủ cần hash riêng |
| `timings` | Giây ghi và kiểm tra từng bảng, cùng thời gian huấn luyện. Không cộng tùy ý thành thời gian toàn flow |

Đối soát nghiệp vụ dùng `pipeline/checks.py`, `pipeline/verify.py` và mốc cố định trong `config/regression.json`. Hợp đồng công bố nằm tại `pipeline/publication.py`. Tệp thử tồn tại trên MinIO chưa đủ để kết luận một lượt đã công bố. Reader cần giải quyết con trỏ, kiểm manifest rồi đọc các bảng trong cùng lần thử.
