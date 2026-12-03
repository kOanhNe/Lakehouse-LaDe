# Phase 1 · Tính đúng đắn của ETA tại lúc nhận

Audit trên workspace có HEAD `17f66f7`, gồm các thay đổi V3 đang có sẵn.
Mục tiêu của Phase 1 là giữ đúng mốc thông tin, tập ứng viên và mẫu số
đánh giá. Kết quả Yantai là đánh giá phát triển hồi cứu.

## 1. Phát hiện từ audit

| Nguồn | Phân loại | Bằng chứng và cách xử lý |
| --- | --- | --- |
| `build_eta_samples` lọc thời lượng dương và đã có giờ giao trước khi lấy mẫu theo hash | Sai lệch chọn mẫu theo khả năng quan sát nhãn | Với Yantai đã kiểm SHA-256 và cùng giới hạn 12 đơn mỗi shipper–ngày, lấy mẫu trước khi lọc nhãn cho 123.247 khóa, còn lấy sau lọc cho 123.117 khóa. Có 248 khóa chỉ ở cách thứ nhất và 118 khóa chỉ ở cách thứ hai. `build_protocol_b_samples` vẫn dùng tập cũ cho phép tái lập. V3 giữ mọi lượt nhận hợp lệ rồi gắn nhãn theo mục đích sử dụng. |
| B lịch sử dựng hàng chờ từ cùng tập đã lọc nhãn | Rò rỉ vào feature | Một đơn đang chờ có thể vắng mặt trong lịch sử vì kết quả của nó về sau bị coi là không hợp lệ. B dùng lịch sử quan sát trong notebook 06 đã thay các feature này bằng `attach_observed_context`, song tập truy vấn notebook vẫn là tập lấy mẫu cũ. V3 tách cả tập truy vấn và đặc trưng khỏi điều kiện nhãn. |
| `truncate_as_of` che giờ giao nhưng để lại thời lượng và một số cột suy ra | Rò rỉ ở đầu ra helper | Helper giờ che nhãn và thuộc tính kết quả của đơn chưa giao. GPS và khoảng cách suy ra được che khi timestamp GPS chưa khả dụng, kể cả khi đơn đã giao. Yantai hiện có 0 dòng GPS giao sau giờ giao và 0 dòng thiếu timestamp GPS giao. Ca GPS về muộn được kiểm bằng fixture, vì vậy đây là đường rò có thể xảy ra với đầu vào khác. |
| V3 từng chia ngày từ toàn bộ danh sách nhận | Thiết kế đánh giá phụ thuộc phạm vi dữ liệu | Trước khi sửa, thêm ngày 01/11 vào danh sách nhận dịch mốc train từ 19/08 sang 20/08 và mốc hết validation từ 25/09 sang 26/09. V3 giờ lấy mốc lịch cố định từ cấu hình. Các ngày trong tập tuning và conformal có ranh giới độc lập với số nhãn khả dụng. |
| Nhãn đến sau mốc fit hoặc tuning | Rò rỉ nhãn vào huấn luyện | Audit script A-lite/B trước lượt ổn định V3 đếm 18 nhãn train và 18 nhãn tuning chưa có tại mốc tương ứng. Script hồi cứu hiện có kiểm tra cả hai mốc. Phase 1 kiểm thử cả trường hợp nhãn xuất hiện đúng cutoff, vốn nằm ngoài tập được dùng. |
| Protocol P và bản PIT từ bài báo | Rò rỉ feature và giới hạn cohort | `spd` lấy lịch sử toàn file. `ntodo` và `rank` phụ thuộc việc lọc theo nhãn. Làm sạch quỹ đạo, `ndone` và cửa sổ 24 đơn còn có phụ thuộc tương lai. Bản PIT chẩn đoán một số phụ thuộc trên các cặp đã chọn. Giao thức gốc và báo cáo đã công bố tiếp tục phục vụ việc tái lập. [Audit Protocol P](leak_inventory.md#audit-protocol-p) |

Rò rỉ feature xảy ra khi giá trị đưa vào mô hình phụ thuộc thông tin sau
truy vấn. Sai lệch chọn mẫu xảy ra khi điều kiện chọn đơn làm thay đổi
nhóm được đánh giá. Giới hạn cohort của Protocol P, ví dụ thời gian còn
lại trong (0, 120] phút, là một phần của bài toán nghiên cứu. V3 báo cả
số dự đoán và tỷ lệ có nhãn để người đọc thấy phạm vi mà MAE đại diện.

Notebook 04 dựng lịch sử Spark từ các sự kiện sớm hơn giờ nhận, rồi mới
ghép Fact để lấy nhãn. Fit yêu cầu cả nhận và giao trước cutoff.
StringIndexer, OneHotEncoder và điền thiếu dùng tập fit. Lát ≤24 giờ
được tính sau dự đoán. Notebook 06 tiếp tục trình bày benchmark batch
Protocol B với cohort cũ. [Nguồn dữ liệu và cách chia tập](training_data_lineage.md)

## 2. Luồng trước và sau

Trước Phase 1, đầu ra V3 đã dựng feature từ lượt nhận. Hàm còn suy ra
phân đoạn từ toàn bộ ngày nhận và ghép nhãn ngay trong bảng truy vấn.

```python
queries["split"] = assign_time_split(queries, time_boundaries(queries, "query_ts"), "query_ts")
return queries.join(labels[TARGET], on="order_id", validate="one_to_one"), labels
```

Phase 1 trả về hai bảng riêng. Mỗi ứng viên có khóa đơn duy nhất, giờ
nhận parse được và mã shipper. Một ngày hoặc một đơn chưa có kết quả
vẫn dựng được feature. Các cột vị trí có thể thiếu và được điền bằng
median học từ tập fit khi mô hình cần dùng.

```python
queries, labels = build_acceptance_spine(events)
train, tuning, conformal, candidates = fixed_acceptance_windows(queries, labels, **windows)
predicted = model.predict(candidates[features])
scores = candidates[["order_id", "query_ts"]].join(predicted.set_axis(candidates.index))
scores = scores.join(labels[TARGET], on="order_id", validate="one_to_one")
```

Offline và `predict_order` cùng gọi `build_observed_accept_features`.
Vai trò `observed_completed` chỉ chiếu các trường thực sự dùng. Vị trí
lần giao trước trong bộ feature này là tọa độ điểm đến đã có khi nhận
đơn đó. Payload GPS giao hàng được loại khỏi đường feature. Khi các
sự kiện của đơn khác trùng timestamp truy vấn, cách tính hàng chờ và
lịch sử giao dùng các sự kiện sớm hơn. Đơn giao qua nửa đêm được tính
theo timestamp đầy đủ. Một lượt giao bằng 0 phút đã quan sát có thể
đóng hàng chờ V3, trong khi thống kê thời lượng và nhãn vẫn dùng thời
lượng dương.

## 3. Thiết kế đánh giá cố định

[Cấu hình Phase 1](../../config/eta-phase1-v3.yaml) khóa SHA-256 của CSV
Yantai, tập ứng viên đầy đủ, 21 feature theo thứ tự, ba quantile LightGBM,
siêu tham số, seed 42, early stopping 100 vòng và danh sách metric. Các
mốc dưới đây được khóa để tái chạy đúng cửa sổ V3 đã dùng, theo giờ
Asia/Shanghai. Mỗi giới hạn bên phải là mốc loại trừ.

| Phần | Giờ nhận của ứng viên | Nhãn phải xuất hiện trước |
| --- | --- | --- |
| Fit | Trước 30/08/2022 | 30/08/2022 |
| Tuning | Từ 30/08 đến trước 06/09/2022 | 06/09/2022 |
| Conformal | Từ 06/09 đến trước 13/09/2022 | 13/09/2022 |
| Dự đoán và chấm | Từ 13/09 đến trước 25/09/2022 | Sau dự đoán, ghép nhãn hợp lệ có trong bản CSV đã khóa |

Mốc vùng–giờ và P50 chấm trên đúng các khóa có nhãn trong cùng cửa sổ.
JSON công bố số ứng viên, số dự đoán, số có nhãn, số chưa chấm và độ bao
phủ nhãn. Một tập chấm thiếu toàn bộ nhãn vẫn có dự đoán và coverage 0%,
với các metric sai số để trống. Tập tháng 10 của nghiên cứu trước và các
cửa sổ rolling Yantai đều đã được xem. Đánh giá độc lập cần giai đoạn
dữ liệu mới.

## 4. Kiểm thử

```powershell
.venv/Scripts/python.exe -m pytest -m "not integration" -q
.venv/Scripts/python.exe -m scripts.checks.validate_schema
.venv/Scripts/python.exe -m scripts.experiments.run_eta_v3 --output debug-logs/v3/phase1-rerun
```

Bộ kiểm thử trước sửa có **61 đạt, 8 Spark bỏ qua và 3 integration
ngoài lượt chạy** trên Windows. Dùng thư mục output mới để giữ được
bản dự đoán của từng lượt.

| Nội dung | Bao phủ |
| --- | --- |
| Cắt sự kiện tương lai | Test có sẵn trên Yantai thật. Mở rộng sang toàn bộ vector 21 feature của V3 và bỏ các cột GPS giao khỏi lịch sử. |
| Sửa dữ liệu tương lai | Test cũ thay giờ giao và GPS của đơn pending. Test mở rộng xác nhận quyền thành viên của ứng viên ổn định khi che nhãn, và dự đoán của mô hình đã nạp vẫn khớp khi sửa giờ giao, GPS và thêm một lần nhận tương lai. |
| Suy luận một đơn và parity | Test cũ đối chiếu offline và single-order. Ca V3 còn kiểm ứng viên có `delivery_ts` trống, dữ liệu chỉ một ngày, cùng timestamp nhận và giao, và đơn giao qua ngày mới. |
| Tập thời gian và nhãn | Test cũ kiểm chronological split, mốc rolling và nhãn fit. Test mới kiểm cả ba cutoff cố định, nhãn giao đúng cutoff, và tập chấm vẫn giữ ứng viên thiếu nhãn. |
| Tiền xử lý và mốc mô hình | Test cũ kiểm median từ fit và từ chối suy luận trước `available_from`. Test mở rộng kiểm thêm cột nhãn hoặc GPS vào frame dự đoán không đổi đầu ra, vì booster chỉ nhận 21 cột đã lưu. |
| GPS sau giờ giao | Test mới kiểm một lần giao đã quan sát được nhưng GPS đến muộn. Số đơn đã giao được giữ, khoảng cách chỉ có sau khi GPS đến. |

Ở lượt nghiệm thu Phase 1, Windows đạt **63 test**. Môi trường này
bỏ qua 8 test Spark và marker loại 3 test integration. Hai test Spark
liên quan trực tiếp chạy riêng trong Docker đều đạt. Kết quả hồi quy
sau khi tích hợp các phase nằm trong [trạng thái triển khai](../implementation_status.md#kiểm-thử).

- `test_spark_baseline_features_do_not_depend_on_future_labels`
- `test_interval_model_is_saved_only_after_mysql_metrics`

Kiểm tra `config/schema.yaml` đạt. Test bất biến trên dữ liệu thật đối
chiếu toàn bộ 21 feature cho 116.223 truy vấn nhận trước 15/08/2022 khi
che sự kiện tương lai. CSV có 2.987 đơn nhận và giao ở hai ngày khác
nhau. Fixture kiểm riêng trường hợp giao qua nửa đêm và thứ tự các sự
kiện đồng timestamp.

## 5. Kết quả trước và sau trên cùng tập đơn

So phép chạy Phase 1 với bản V3 trước sửa trong workspace. Hai lượt
dùng cùng CSV nguồn, seed, khóa đơn, timestamp truy vấn và nhãn. Tệp
`predictions.csv` và `eta_model.json` khớp từng byte giữa hai lượt.

| Chỉ số | V3 trước Phase 1 | V3 với cấu hình Phase 1 |
| --- | ---: | ---: |
| Nhãn dùng cho fit / tuning / conformal | 133.147 / 8.802 / 8.656 | 133.147 / 8.802 / 8.656 |
| Ứng viên / có dự đoán | 12.519 / 12.519 | 12.519 / 12.519 |
| Dự đoán có nhãn hợp lệ | 12.504 | 12.504 |
| Dự đoán chưa chấm | 15 | 15 |
| Độ bao phủ nhãn | 99,88% | 99,88% |
| MAE trung vị vùng–giờ | 136,67 phút | 136,67 phút |
| MAE P50 LightGBM | 94,85 phút | 94,85 phút |
| ACC@30 P50 | 32,56% | 32,56% |
| Độ phủ thực nghiệm của khoảng 80% | 83,08% | 83,08% |

Coverage ở cột trước được tính lại từ hai số đếm. Cột sau xuất coverage
trực tiếp trong `summary.json`. Kết quả này đối chiếu với lượt V3 cùng
cohort. Các bảng rolling và holdout lịch sử dùng tập lấy mẫu riêng.

### Một đơn thật chưa có nhãn hợp lệ

Đơn `2053494` được nhận lúc **15:19 ngày 13/09/2022**. Hàng nhận của đơn
có shipper `3418`, vùng `86`, AOI `52932` loại `1`, tọa độ đích
`(37.44078, 121.42998)`. GPS nhận `(37.41097, 121.38050)` được ghi
đúng lúc nhận. Bảng feature cho đơn này được dựng từ 151.862 lượt nhận
sớm hơn, sau khi che giờ giao từ mốc truy vấn trở đi và bỏ cột GPS giao.
Thời lượng bằng 0 trong bản CSV tạo ra nhãn trống khi ghép để chấm.

Vector đầu vào thực tế, làm tròn để đọc.

| Feature | Giá trị | Feature | Giá trị |
| --- | ---: | --- | ---: |
| `pending_order_count` | 0 | `completed_order_count` | 3.314 |
| `courier_avg_min` | 251,527761 | `distance_to_last_delivery_km` | 1,738720 |
| `candidate_lat` | 37,440780 | `candidate_lng` | 121,429980 |
| `candidate_aoi_type` | 1 | `candidate_region_id` | 86 |
| `accept_hour` | 15,316667 | `accept_to_stop_km` | 5,484363 |
| `aoi_past_avg_min` | 181,846154 | `aoi_past_count` | 182 |
| `courier_accepted_today` | 23 | `courier_delivered_today` | 23 |
| `courier_idle_min` | 71 | `aoi_recent_count` | 52 |
| `aoi_recent_avg_min` | 226,519231 | `region_hour_recent_count` | 58 |
| `region_hour_recent_avg_min` | 126,517241 | `courier_recent_avg_min` | 277,877934 |
| `courier_recent_gap_avg_min` | 14,456311 | | |

`predict_order` từ mô hình đã nạp trả về P10 **48,50**, P50 **84,62**,
P90 **202,67** phút, khoảng 80% **31,11–220,06** phút và hạn P90 đã
hiệu chỉnh **232,62** phút. Cờ vượt mốc minh họa 360 phút là `false`.
Các giá trị dự báo khớp bản xuất theo lô trong ngưỡng tuyệt đối
`1e-9` phút.

Tệp chạy thật của lượt Phase 1 nằm trong
`debug-logs/v3/phase1-frozen-42`. Để kiểm lại ví dụ, nạp mô hình bằng
`AcceptEtaIntervalModel.load`, lấy đúng các cột `candidate` của đơn
`2053494` và truyền lịch sử trước giờ nhận vào `predict_order`.

## 6. Phạm vi còn lại và tệp đổi

LaDe cho biết thời điểm sự kiện. Phase 1 giả định lượt nhận và giao
được quan sát tại timestamp đó. Độ trễ đồng bộ, deadline cam kết từng
đơn và thay đổi phân phối tại điểm vận hành cần dữ liệu mới. Các bản
Protocol P và PIT vẫn phục vụ tái lập và phân tích độ nhạy theo thiết
kế đã công bố. Các kết quả V3 ở trên dùng cửa sổ phát triển đã xem.

- Hợp đồng và cấu hình: `config/schema.yaml`, `config/eta-phase1-v3.yaml`.
- Tạo feature, tách nhãn và fit: `src/eta/dataset.py`, `src/eta/features.py`,
  `src/eta/intervals.py`, `src/eta/model.py`.
- Chạy đánh giá và kết nối một lần gọi feature: `scripts/experiments/run_eta_v3.py`,
  `src/lakehouse/dispatch.py`.
- Kiểm thử: `tests/test_eta_contract.py`, `tests/test_eta_accept_benchmark.py`,
  `tests/test_eta_v3.py`.
- Báo cáo: `docs/eta/phase1_ml_correctness.md`, `docs/eta/leak_inventory.md`,
  `docs/v3.md`.
