# Giới hạn đã đo và cách xử lý

Các số dưới đây sinh từ script trong `scripts/`, chạy trên `data/delivery_yt.csv`.

## 1. Bộ lọc nhãn 1-120 phút của bài báo (`scripts/experiments/run_label_sensitivity.py`)
Bài báo chỉ giữ cặp (truy vấn, đơn) có số phút còn lại trong (0, 120]. Bộ lọc này loại khoảng 48% cặp. Bảng dưới cho thấy kết quả thay đổi thế nào khi đổi ngưỡng (LightGBM seed 42; kết quả chính thức dùng 3 seed):

| Ngưỡng nhãn | Giữ lại % cặp | MAE trung vị | MAE SPEED | MAE LightGBM | ACC@20 LightGBM |
|---:|---:|---:|---:|---:|---:|
| 60 phút | 28,9 | 14,0 | 19,5 | 11,0 | 84,8% |
| **120 phút (bài báo)** | **51,8** | **28,5** | **33,6** | **20,7** | **59,2%** |
| 240 phút | 80,0 | 50,2 | 55,2 | 36,2 | 41,7% |
| 480 phút | 97,7 | 70,5 | 75,7 | 53,9 | 35,9% |

Đọc: sai số tuyệt đối phụ thuộc rất mạnh vào ngưỡng, nên con số 20,7 phút chỉ đúng cho đơn sắp giao. Điều **không đổi** là thứ tự mô hình: LightGBM luôn tốt hơn mốc trung vị khoảng 22-28% ở mọi ngưỡng, và SPEED luôn kém mốc trung vị. Vì vậy kết luận "học từ dữ liệu tốt hơn công thức khoảng cách / tốc độ" không phụ thuộc vào bộ lọc, còn con số MAE tuyệt đối thì có.

## 2. Tập truy vấn của A-lite / B (`prereg.yaml`)
`query_grid` nay được dùng: mỗi (shipper, ngày) giữ tối đa 12 truy vấn, chọn bằng băm xác định (seed 42), A-lite và B dùng chung tập này (123.117 dòng thay vì 206.062). Trên tập chung đó, LightGBM test MAE: A-lite 114,2, B 117,5 phút (mốc trung vị 182,3). Chênh lệch do leakage khoảng 3 phút, không lớn.

## 3. SCD2 shipper (`scripts/checks/scd2_evidence.py`)
Chỉ 3/205 shipper (1,5%) đổi khu vực chính, với 21 lần đổi; nếu chỉ lưu khu vực hiện tại thì 1.977/206.431 đơn (1,0%) bị gán sai khu vực của shipper tại ngày nhận. Kết luận: SCD2 đúng về mặt dữ liệu nhưng tác động nhỏ trên bộ dữ liệu này. Đồ án **không** khẳng định SCD2 làm ETA chính xác hơn; nó là thành phần kiến trúc.

## 4. Phạm vi so sánh kết quả ETA

- Protocol P là bài toán tái lập ngoại tuyến để đối chiếu mô tả với bài báo. Tốc độ shipper, tập ứng viên và cửa sổ có phụ thuộc dữ liệu tương lai. Xem [audit Protocol P](leak_inventory.md#audit-protocol-p).
- Protocol B là bài toán dùng để đánh giá ETA vận hành tại lúc nhận đơn. Phép so với A-lite là nghiên cứu leakage trước đây. Benchmark mới so LightGBM và Spark trên cùng đơn lúc nhận.
- Spark LR/GBT trong Prefect là baseline thời lượng giao hàng tại lúc nhận. Tập chấm riêng gồm mọi đơn Fact có nhãn hợp lệ từ ngày cắt. Lát ≤24 giờ là báo cáo sau dự đoán. Kết quả Spark trên cùng mẫu Protocol B nằm trong benchmark riêng.

MAE khoảng 20,7 phút mô tả LightGBM trên tập test của Protocol P. Mỗi phép xếp hạng dùng các mô hình có cùng thời điểm truy vấn, nhãn và tập đánh giá. Xem [bảng vai trò trong README](../../README.md#1-bài-toán).

## 5. Kiểm tra ETA lúc nhận đơn cho vận hành

Chọn B + AOI + GPS dựa trên validation của benchmark và khóa cách chấm tại tag
`eta-accept-holdout-v1`. Các phương án cùng dự đoán số phút từ nhận đến giao
trên các đơn test của Protocol B. CSV Yantai và quy tắc chọn truy vấn theo
ngày lấy từ `config/prereg.yaml`. So với trung vị train, trung vị theo vùng
và khung bốn giờ, và Protocol B gốc. Trung vị theo nhóm dùng tối thiểu 30 đơn
train, rồi lùi về trung vị toàn train với nhóm ít dữ liệu.

Chỉ dùng nhãn train có trước validation. Chỉ dùng nhãn validation có trước
ngày bắt đầu test để dừng sớm và lấy sai số hiệu chỉnh. Chạy seed 42–44.
Chấm MAE, P90 sai số tuyệt đối, ACC@30, ACC@60 và tỷ lệ dự đoán sớm hơn
thực tế trên 60 phút. Giữ toàn bộ đơn trong tập test đã đăng ký.

Với B + AOI + GPS, thử khoảng dự đoán từ phân vị 10% và 90% của sai số
có dấu trên validation. Đo tỷ lệ đơn test lọt khoảng cùng độ rộng trung vị.
Để thử ưu tiên kiểm tra đơn lâu, chọn 10% đơn có ETA dài nhất và đếm số đơn
thực tế mất hơn ba giờ. Ba giờ và 10% là mốc minh họa cho cách dùng nội bộ.

~~~bash
python -m scripts.experiments.run_eta_accept_benchmark --holdout
~~~

### Kết quả trên 25.345 đơn nhận từ 25/09 đến 31/10/2022

Mỗi phương án đọc cùng một tập test trên CSV Yantai. Có 73.107 đơn để fit và
24.629 đơn validation có nhãn trước khi bắt đầu test. Các hàng LightGBM là
trung bình qua seed 42–44. [Kết quả theo seed](../../reports/eta/eta_accept_benchmark_holdout.csv)

| Phương án | MAE (phút) | ACC@30 | ACC@60 | P90 sai số (phút) | Dự đoán sớm hơn thực tế trên 60 phút |
| --- | ---: | ---: | ---: | ---: | ---: |
| Trung vị train | 182,28 | 13,78% | 28,01% | 315,00 | 37,43% |
| Trung vị theo vùng và khung giờ | 142,57 | 17,84% | 34,89% | 280,00 | 34,75% |
| Protocol B | 118,66 | 24,75% | 45,84% | 233,92 | 27,64% |
| B + AOI + GPS | 114,63 | 28,21% | 49,35% | 229,81 | 23,21% |

B + AOI + GPS giảm MAE 4,03 phút so với B. Trên 100 đơn, khoảng 72 đơn
lệch quá 30 phút và 23 đơn giao muộn hơn ETA trên một giờ. Khoảng dự đoán
nhắm 80% phủ thực tế 76,56% với độ rộng trung vị 295,39 phút. Kết quả này
chưa phù hợp để báo một giờ giao cụ thể cho khách.

### Phạm vi thử nghiệm nội bộ

Trong mô phỏng xếp hạng cả tập test, chọn 2.535 đơn có ETA dài nhất.
Trong nhóm này, 96,90% đơn thực tế mất hơn ba giờ. Tỷ lệ của toàn tập là
53,55%. Đối chiếu bổ sung với cách xếp 2.535 đơn theo trung vị vùng và
khung giờ cho tỷ lệ 71,91%. Với hai cách, các ETA bằng nhau được xếp
theo thời điểm nhận rồi đến mã đơn. Nhóm B + AOI + GPS bao phủ 18,10%
tổng số đơn trên ba giờ, phù hợp để thử ưu tiên kiểm tra khi năng lực
theo dõi có hạn. Kết quả này đo xếp hạng ngoại tuyến. Kiểm chứng vận
hành cần ghi dự báo tại từng lần nhận đơn và so với kết quả giao sau đó.

Repo hiện huấn luyện và chấm theo batch. Dashboard đọc metric đã ghi.
Khi bỏ thời điểm giao và nhãn của đơn `2641862`, `build_eta_samples()`
bỏ đơn đó khỏi bảng mẫu có nhãn. Builder sự kiện mới dựng được đặc trưng
cho đơn còn mở. Dự đoán thực tế khi nhận đơn cần lưu và nạp lại mô hình
cùng median đã chốt, rồi ghi dự báo trước khi biết kết quả giao. Phép đo
trên Yantai chỉ dùng đơn có nhãn giao hàng từ năm 2022. [Đặc trưng theo sự kiện](../../src/eta/features.py) · [Bước batch Protocol B](../../notebooks/06_eta_accept.ipynb)

Một hướng để cải thiện ETA vận hành là đo thời gian theo tuyến đường
và thêm trạng thái hàng chờ đã quan sát. DeepETA của Uber dùng dữ liệu
tuyến đường và giao thông thời gian thực rồi dùng ML hiệu chỉnh.
[Thiết kế DeepETA](https://www.uber.com/us/en/blog/deepeta-how-uber-predicts-arrival-times/)

## 6. Giới hạn của bản hàng chờ và lịch sử

1. Audit định lượng ảnh hưởng của `spd`, `ntodo` và `rank` trong Protocol P
   bằng một biến thể thử nghiệm. Điểm tái lập Protocol P đi kèm giới hạn
   cohort và các phụ thuộc tương lai đã công bố. Với baseline Spark cũ,
   phép xấp xỉ bằng LightGBM đo ảnh hưởng của trung bình shipper có nhãn
   của chính dòng. Notebook 04 hiện tính lịch sử từ các sự kiện đã quan sát
   và dùng nhãn fit đã có trước ngày cắt. [Phép đo leakage](leak_measurement.md)
2. Trên 24.647 đơn ở ba cửa sổ phát triển rolling-origin, thêm hàng chờ
   và lịch sử giảm MAE từ 109,82 xuống **104,16 phút** qua seed 42–44 khi
   giữ nguyên LightGBM và bộ đặc trưng nền theo sự kiện. Mức giảm là
   **5,66 phút** so với bộ đặc trưng nền và **5,36 phút** so với cấu hình
   lịch sử. Cả ba cửa sổ đã dùng để chọn đặc trưng. Holdout ở mục 5 thuộc
   cấu hình B + AOI + GPS lịch sử và từng được xem trong một lượt thăm dò
   với bộ đặc trưng gần giống. CSV Yantai có đơn nhận tới 31/10/2022, cũng
   là ngày cuối của holdout đã xem. Để
   đánh giá bản hàng chờ độc lập, cần chốt đặc trưng, cấu hình và cách chấm
   trước khi chấm một lần trên giai đoạn mới. [Kết quả rolling-origin](training_data_lineage.md#35-so-sánh-rolling-origin-trên-cùng-mã-đơn)
3. Spark LR/GBT trong Prefect là baseline tham chiếu. Notebook 04 giữ cấu
   hình 40 cây cố định để mỗi lần chạy chỉ cần một lượt fit GBT với số cây
   giới hạn. Trong benchmark cùng đơn và cùng bộ đặc trưng hàng chờ và lịch
   sử với seed 42, GBT đã hiệu chỉnh đạt **126,39 phút** và LightGBM đạt
   **103,71 phút**. Chênh lệch là 22,68 phút với khoảng tin cậy 95% từ 20,03
   đến 25,68 phút. Kết quả phản ánh các cấu hình đã thử và chưa tách được
   ảnh hưởng riêng của loss hay step size. [Đối chứng Spark và LightGBM](training_data_lineage.md#đối-chiếu-lightgbm-và-spark)

Bản mới đạt ACC@30 **31,88%**, tức khoảng **68 trên 100 đơn** lệch quá
30 phút. P90 sai số tuyệt đối khoảng **222 phút**. Mức này còn xa yêu cầu
hứa một ETA trong vòng ±30 phút cho khách. Dữ liệu Yantai thiếu sự kiện
hủy đơn, nên đơn đã nhận có thể còn trong hàng chờ khi thiếu lần giao hợp
lệ. Đo độ phủ phân vị và thử nghiệm dự báo có dấu thời gian lúc nhận là
các phép đánh giá riêng. [Chi tiết mẫu và kết quả](training_data_lineage.md#35-so-sánh-rolling-origin-trên-cùng-mã-đơn)

Ở seed 42, trên 24.647 đơn phát triển, sai lệch trung bình của mô hình
dự đoán điểm (dự đoán trừ thực tế) là **−25,90 phút** với MAE **103,71 phút**.
Hàm mất mát L1 tối ưu median có điều kiện. Sai lệch trung bình âm cho biết
mức dự đoán thấp trên tập này. Chạy lại phép đo bằng lệnh sau và đọc
`mean_error_min` của hàng `pooled` cho `protocol_b_queue_history`.

~~~powershell
python -m scripts.experiments.run_eta_accept_benchmark --rolling-origin --seed 42 --output debug-logs/eta-benchmark/point-seed42.csv
~~~

Lượt rà soát seed 42 báo cáo một phép thử ba đặc trưng liên quan đến tuổi
đơn cũ nhất còn chờ và số đơn nhận/giao trong 60 phút trước truy vấn. Trên
cùng mã đơn, thời điểm truy vấn và nhãn, MAE gộp đi từ **103,71** xuống
**103,57 phút**. Chênh lệch là −0,14 phút, với khoảng tin cậy 95% từ −0,65
đến +0,38 phút. Riêng cửa sổ 2, MAE tăng từ 104,00 lên 105,17 phút. Mức
chênh lệch gộp chưa đủ bằng chứng để ưu tiên nhóm đặc trưng này.

Lát lô một đơn chiếm 26,9% số đơn và 39,4% tổng sai số tuyệt đối. Cỡ lô
được dựng từ toàn bộ đơn cùng shipper và phút nhận, nên lát này dùng để
mô tả sai số sau khi chấm. [CSV benchmark](../../reports/eta/eta_accept_benchmark_rolling.csv)

## 7. Khoảng ETA lúc nhận đơn

Thí nghiệm dùng `data/delivery_yt.csv` đã kiểm tra SHA-256 theo `prereg.yaml`,
cùng mã đơn và bộ đặc trưng `protocol_b_queue_history` ở mục 6. Nhãn là số
phút từ nhận đến giao. Tập chấm gồm 24.647 đơn trong ba cửa sổ phát triển
từ 19/08 đến 24/09/2022. [Nguồn mẫu và đặc trưng](training_data_lineage.md#35-so-sánh-rolling-origin-trên-cùng-mã-đơn)

1. Mỗi cửa sổ dùng phần fit của rolling-origin. Các ngày trong tập hiệu chỉnh
   được chia đôi theo thứ tự thời gian. Nửa đầu dùng để dừng sớm theo quantile
   loss, nửa sau dùng để tính hiệu chỉnh conformal. Nhãn phải có trước mốc
   bắt đầu giai đoạn kế tiếp.
2. LightGBM học P10, P50 và P90 bằng ba mô hình quantile. Giá trị thiếu được
   điền bằng median trên tập fit. Ba dự đoán được đưa về không âm và sắp thứ
   tự trước khi hiệu chỉnh. Mốc vùng–giờ lấy ba phân vị của nhãn fit theo
   vùng và khung giờ 4 tiếng. Nhóm có dưới 30 đơn dùng phân vị của toàn bộ fit.
3. Khoảng 80% dùng điểm `max(P10 - y, y - P90)`. Với `n` nhãn conformal,
   lấy điểm ở hạng `ceil(0,80 × (n + 1))` theo thứ tự tăng dần. Trừ giá trị
   này khỏi P10 và cộng vào P90. Cận dưới tối thiểu bằng 0 và khoảng luôn
   chứa P50. Hạn hứa P90 hiệu chỉnh riêng bằng điểm `y - P90` ở hạng
   `ceil(0,90 × (n + 1))`. Hạn hứa tối thiểu bằng P50. Hai phương án dùng
   cùng cách hiệu chỉnh trên cùng các đơn. [Romano, Patterson và Candès (2019)](https://proceedings.neurips.cc/paper_files/paper/2019/file/5103c3584b063c431bd1268e9b5e76fb-Paper.pdf)

`late_risk` được gắn khi hạn hứa P90 vượt thời hạn được nhập bằng
`--deadline-minutes`. Ví dụ dùng 360 phút tính từ lúc nhận. Báo cáo lưu
tỷ lệ trễ nền, tỷ lệ gắn cờ, precision, recall và lift. Lift là precision
chia cho tỷ lệ trễ nền. Precision thiếu khi tập gắn cờ rỗng, recall thiếu
khi tập giao trễ rỗng, và lift cần cả hai tập có dữ liệu.

### Kết quả trên tập phát triển

Kết quả dưới đây dùng seed 42 và LightGBM 4.7.0. Khoảng tin cậy 95% dùng
2.000 lượt bootstrap theo 3.579 cụm shipper–ngày.

| Mô hình | Độ phủ trước hiệu chỉnh | Độ phủ sau hiệu chỉnh (KTC 95%) | Rộng trung bình (phút) | Rộng trung vị (phút) | Trần khoảng trung vị (phút) |
| --- | ---: | ---: | ---: | ---: | ---: |
| LightGBM, khoảng 80% | 71,54% | 79,80% (79,14–80,48%) | 299,63 | 247,00 | 374,55 |
| Vùng–giờ, khoảng 80% | 78,63% | 79,98% (79,31–80,60%) | 429,79 | 378,00 | 465,80 |

| Mô hình | Đúng hạn P90 | Trễ hạn P90 | Hạn P90 trung bình (phút) | Hạn P90 trung vị (phút) |
| --- | ---: | ---: | ---: | ---: |
| LightGBM | 90,59% | 9,41% | 454,68 | 391,88 |
| Vùng–giờ | 90,60% | 9,40% | 518,04 | 485,80 |

Pinball loss dùng ba phân vị đã sắp thứ tự và chặn dưới ở 0, trước khi
áp dụng conformal. Với phân vị `q` và sai số `e = thực tế - dự đoán`,
mỗi đơn đóng góp `max(q × e, (q - 1) × e)`. Bảng dùng trung bình theo đơn,
đơn vị phút.

| Mô hình | P10 | P50 | P90 | Sai lệch trung bình P50 (phút) |
| --- | ---: | ---: | ---: | ---: |
| LightGBM | 18,52 | 52,44 | 35,17 | −26,52 |
| Vùng–giờ | 24,18 | 73,96 | 46,79 | −51,91 |

LightGBM thu hẹp độ rộng trung vị **34,7%** ở mức phủ gộp gần nhau.
Với tỷ lệ đúng hạn P90 xấp xỉ bằng nhau, hạn hứa ngắn hơn **93,92 phút
ở trung vị (19,3%)** và **63,36 phút ở trung bình**. Khoảng điển hình vẫn
rộng hơn 4 giờ và hạn hứa trung vị khoảng 6,5 giờ.

| Lát của LightGBM, seed 42 | Số đơn | Độ phủ khoảng 80% | Đúng hạn P90 |
| --- | ---: | ---: | ---: |
| 19–31/08 | 8.642 | 80,50% | 90,72% |
| 01–12/09 | 8.395 | 76,49% | 88,15% |
| 13–24/09 | 7.610 | 82,65% | 93,14% |
| Lô một đơn | 6.639 | 76,29% | 88,30% |
| Lô 2–3 đơn | 8.628 | 80,35% | 90,99% |
| Lô từ 4 đơn | 9.380 | 81,77% | 91,84% |
| Nhận từ 04:00 đến trước 08:00 | 328 | 70,12% | 81,10% |
| Vùng 162 | 571 | 59,19% | 63,92% |
| Thời lượng thực tế >24 giờ | 594 | 57,07% | 60,27% |

Cỡ lô được tính theo các đơn cùng shipper và phút nhận để cắt lát báo cáo.
Lát >24 giờ được tính sau dự đoán. Với hạn minh họa 360 phút, tỷ lệ trễ
nền là **24,25%** (5.977/24.647). LightGBM gắn cờ **58,50%** số đơn
(14.419/24.647), trong đó 5.550 đơn thực tế giao quá hạn. Precision là
**38,49%**, recall **92,86%**, lift **1,59 lần**. Recall cao đi cùng số
cờ lớn, nên quy tắc này chỉ phù hợp để minh họa một hạn giao cố định.
Một hàng đợi theo dõi có giới hạn cần phép đo riêng cho điểm xác suất trễ
đã hiệu chỉnh và ngưỡng theo chi phí xử lý.

Qua seed 42–44, độ phủ gộp 79,80–80,22%, độ rộng trung vị 247–251 phút,
và đúng hạn P90 90,30–90,59%. Chạy lại seed 42 cho cùng báo cáo và cùng
dự đoán theo đơn. Chênh lệch độ phủ giữa các cửa sổ lớn hơn độ rộng của
khoảng tin cậy gộp. Bootstrap mô tả biến động lấy mẫu trong giai đoạn đã
chấm. Bảo đảm conformal dựa trên giả định các quan sát có thể hoán đổi,
trong khi dữ liệu chấm theo thời gian có thể đổi phân phối.
[Conformal khi phân phối thay đổi](https://papers.neurips.cc/paper/2021/hash/0d441de75945e5acbc865406fc9a2559-Abstract.html)

Ở cửa sổ 2, có 23 trong 4.713 đơn của nửa conformal (**0,49%**) chưa có
nhãn tại mốc chấm. Tỷ lệ qua ba cửa sổ dao động từ 0,22% đến 0,49%. Đối
chứng hồi cứu giữ nguyên mô hình seed 42 và chỉ bổ sung 23 nhãn muộn khi
tính ngưỡng conformal. Độ phủ cửa sổ 2 tăng từ **76,49% lên 76,55%**.
Trong khi đó, điểm conformal ở hạng 80% là **11,10 phút** trên nửa hiệu
chỉnh và **19,26 phút** trên tập chấm với cùng mô hình. Phần hụt độ phủ
chủ yếu đi cùng dịch chuyển của phân phối điểm theo thời gian. Kết quả
benchmark dùng ngưỡng tính từ các nhãn đã có tại mốc chấm.

Phép thăm dò Mondrian giữ cùng mô hình seed 42 và tính ngưỡng conformal
riêng cho lô 1, 2–3 và từ 4 đơn trên phần hiệu chỉnh của mỗi cửa sổ. Với
lô một đơn, độ phủ tăng từ **76,29% lên 78,94%**, đúng hạn P90 từ
**88,30% lên 89,92%**, và độ rộng trung vị từ **285,37 lên 296,55 phút**.
Hiệu chỉnh chung vẫn là cấu hình benchmark. Cỡ lô của phép thăm dò được
dựng sau khi thấy toàn bộ đơn cùng shipper và phút nhận trong CSV. Khi
dự đoán từng đơn, hiệu chỉnh theo nhóm cần cỡ lô có sẵn tại lúc dự đoán.
[Conformal có điều kiện theo nhóm](https://proceedings.mlr.press/v25/vovk12/vovk12.pdf)

### Hiệu chỉnh lại mỗi ngày

Phép đối chứng giữ ba mô hình phân vị seed 42 và chấm cùng 24.647 đơn.
Vào đầu mỗi ngày chấm, lấy các đơn nhận trong 7 ngày trước đó, từ nửa
conformal trở đi, với `delivery_ts` trước đầu ngày. Tính lại hai ngưỡng
từ các điểm conformal của tập này. Bảng dưới đo **hiệu chỉnh trượt 7 ngày
với α cố định** ở mức phủ danh nghĩa 80% cho khoảng và 90% cho hạn P90.

| Chỉ số | Cố định theo cửa sổ | Hiệu chỉnh đầu ngày |
| --- | ---: | ---: |
| Độ phủ 19–31/08 | 80,50% | 79,60% |
| Độ phủ 01–12/09 | 76,49% | 78,99% |
| Độ phủ 13–24/09 | 82,65% | 81,25% |
| Độ phủ gộp | 79,80% | 79,90% |
| Độ rộng trung vị (phút) | 247,00 | 247,98 |
| Hạn P90 trung vị (phút) | 391,88 | 384,07 |
| Tỷ lệ đúng hạn P90 gộp | 90,59% | 89,88% |

Độ phủ ở cửa sổ yếu nhất tăng 2,50 điểm phần trăm và chênh lệch giữa các
cửa sổ giảm từ 6,17 xuống 2,26 điểm. Cửa sổ đầu giảm 0,90 điểm và tỷ lệ
đúng hạn P90 gộp xuống dưới mức danh nghĩa 90%. Đây là đánh đổi quan sát
trên ba cửa sổ phát triển đã dùng để chọn thiết kế. Hiệu chỉnh đầu ngày
là một lựa chọn trong phép chẩn đoán. Benchmark báo cáo hiệu chỉnh cố định.

Trên cùng 24.647 đơn Yantai, bootstrap ghép cặp dùng 2.000 lượt lấy mẫu
cụm shipper–ngày trong từng cửa sổ. Chênh lệch dưới đây là **trượt trừ cố
định**. Độ lệch được tính từ tỷ lệ thực đo của từng cửa sổ. KTC mô tả
biến động lấy mẫu có điều kiện trên các mô hình đã fit và ba cửa sổ đã chấm.

| Chỉ số | Chênh lệch (điểm phần trăm) | KTC 95% |
| --- | ---: | ---: |
| Độ phủ gộp | +0,10 | [−0,09; +0,30] |
| Tỷ lệ trong hạn P90 gộp | −0,71 | [−0,91; −0,51] |
| Độ lệch tuyệt đối trung bình khỏi 80% qua ba cửa sổ | −1,34 | [−1,71; −0,85] |
| Độ lệch tuyệt đối trung bình khỏi 90% qua ba cửa sổ | −1,37 | [−1,75; −0,80] |

Có 296 đơn chỉ nằm trong hạn của luật cố định và 121 đơn chỉ nằm trong
hạn của luật trượt. [CSV ghép cặp Yantai](../../reports/eta/eta_accept_calibration_yantai.csv)

Adaptive conformal inference (ACI) là hướng tham khảo cho dữ liệu thay đổi
theo thời gian. Quy tắc ACI cập nhật α sau khi quan sát kết quả phủ của các
dự đoán trước. [Gibbs và Candès (2021), mục 2](https://proceedings.neurips.cc/paper_files/paper/2021/file/0d441de75945e5acbc865406fc9a2559-Paper.pdf)

Đoạn 25/09–31/10 của Yantai đã được xem trong lượt thăm dò trước. Phép
đối chứng ghép cặp dùng Chongqing để kiểm tra hiệu quả của luật hiệu chỉnh
trên thành phố khác. [Đối chứng Chongqing](#8-đối-chứng-hiệu-chỉnh-trên-chongqing)

### Tái lập các phép đối chứng

~~~powershell
python -m scripts.experiments.diagnose_interval_drift
~~~

Lệnh kiểm tra SHA-256 của `data/delivery_yt.csv`, rồi fit lại ba phân vị
với seed 42 trên đúng các cửa sổ phát triển. `baseline_*` dùng nhãn đã có
và hiệu chỉnh chung. Các dòng `late_calibration_labels` thêm nhãn vào nửa
conformal trong đối chứng hồi cứu. `score_interval_q80_min` ghi hạng 80%
của điểm trên tập chấm để đối soát. Các dòng `mondrian_batch` tính ngưỡng
riêng theo nhãn đã có của từng nhóm lô. Các dòng `daily_calibration` báo
cáo từng cửa sổ và dòng `all` dùng toàn bộ đơn chấm. Trung vị theo lô và
trung vị gộp được tính trực tiếp theo đơn.
[Script tái lập](../../scripts/experiments/diagnose_interval_drift.py) · [CSV đối chứng](../../reports/eta/eta_accept_interval_diagnostics.csv)

Kết quả phù hợp để demo độ bất định và quy tắc gắn cờ theo hạn giao.
Đánh giá khả năng hứa hạn giao với khách cần một holdout
theo thời gian và dữ liệu vận hành độc lập. Cần ghi dự đoán ngay lúc nhận
đơn và lấy hạn đã cam kết từ hệ thống vận hành để chấm trễ. CSV Yantai
cung cấp thời điểm nhận và giao thực tế, với 360 phút dùng làm hạn minh
họa trong benchmark. So cờ trễ với mốc vùng–giờ trên cùng số đơn có thể
theo dõi. [Giới hạn của holdout Yantai](#6-giới-hạn-của-bản-hàng-chờ-và-lịch-sử)

Trong mô phỏng xếp hạng toàn bộ tập phát triển theo P50, giới hạn theo dõi
là 4.929 đơn, tương đương 20%. Khi P50 bằng nhau, xếp theo giờ nhận rồi đến
mã đơn. Với nhãn minh họa vượt 360 phút, LightGBM đạt AUC 0,852, precision
72,67% và recall 59,93%. Mốc vùng–giờ đạt AUC 0,690, precision 40,98% và
recall 33,80% trên cùng số đơn được chọn. Kết quả đo khả năng ưu tiên hồi
cứu. Hiệu quả khi đưa vào hàng đợi của điều phối viên cần dự báo mang dấu
thời gian và hạn giao thật. [CSV xếp hạng](../../reports/eta/eta_accept_calibration_yantai.csv)

~~~powershell
python -m scripts.experiments.run_eta_accept_benchmark --intervals --seeds 42 43 44 --deadline-minutes 360 --predictions-output reports/eta/eta_predictions_intervals.csv
~~~

CSV tổng hợp ghi số dòng và mốc thời gian mỗi giai đoạn, độ phủ trước và
sau hiệu chỉnh, độ rộng, hạn P90, ba pinball loss và sai lệch trung bình P50. Khi có
`--deadline-minutes`, CSV ghi các chỉ số của cờ theo hạn đã nhập. CSV theo
đơn sinh từ `--predictions-output` để so tay lại dự đoán và nhãn.
[Kết quả từng cửa sổ, lô, vùng, khung giờ và lát thời lượng](../../reports/eta/eta_accept_intervals_rolling.csv) · [Notebook tính tay](../../notebooks/06_eta_accept.ipynb)

Mục **ETA lúc nhận** lấy số gộp và từng cửa sổ seed 42 từ hai CSV benchmark
điểm và khoảng ETA. Phần gộp hiển thị mốc vùng–giờ, khoảng tin cậy bootstrap
theo cụm và hạn P90 theo mô hình tính từ lúc nhận. Mục **Kết quả Prefect
trên CSV lịch sử** mở chi tiết cửa sổ chấm của lượt Prefect. Khi bật
`--eta-intervals 360`, chi tiết có thêm độ phủ theo cỡ lô và cờ trễ nếu
bảng khoảng ETA khớp mã lượt chạy.
[Cách chạy Prefect](../../pipeline/README.md#tuỳ-chọn)

## 8. Đối chứng hiệu chỉnh trên Chongqing

Chongqing thuộc cùng LaDe-D. Tệp Parquet chính thức có 931.351 dòng, đủ 17
cột của bộ đọc LaDe-D và đầy đủ ngày nhận từ 19/08 đến 24/09. URL ghim
revision và SHA-256 nằm trong cấu hình đối chứng. Hai luật dùng chung bộ
đặc trưng `queue_history`, ba mô hình phân vị seed 42 và cách chia theo
ngày 60/20/20. Ba cửa sổ chấm được xác định bằng `rolling_origin_rows`
trên chính Chongqing. Thuật toán được huấn luyện lại theo thời gian trên
lịch sử Chongqing để kiểm tra khả năng chuyển sang thành phố khác của
**luật hiệu chỉnh**. [Nguồn LaDe-D](https://huggingface.co/datasets/Cainiao-AI/LaDe-D/tree/main/data) · [Cấu hình đối chứng](../../config/prereg-addendum-interval-cq.yaml)

Trước khi chấm, tag `eta-calibration-cq-v1` chốt mã và tiêu chí tại
commit `67be266`. Mỗi cửa sổ cần ít nhất 5.000 đơn và 500 cụm shipper–ngày.
Script ghép cùng mã đơn, giờ nhận và nhãn với vector phân vị từ cùng lượt
fit. Luật trượt cập nhật mỗi ngày từ đơn nhận trong 7 ngày trước có nhãn
trước 00:00. Bootstrap lấy mẫu cụm trong từng cửa sổ, dùng chung mẫu cho
hai luật, 2.000 lượt. Độ lệch khỏi mục tiêu được tính bằng trung bình
độ lệch tuyệt đối của ba tỷ lệ cửa sổ.

Luật trượt được chọn khi đồng thời đạt bốn điều kiện.

1. Giảm độ lệch khỏi 90% ít nhất 0,5 điểm phần trăm và cận trên của KTC 95% cho chênh lệch nhỏ hơn 0.
2. Tỷ lệ trong hạn P90 gộp đạt ít nhất 89,5%.
3. Tỷ lệ trong hạn P90 ở cửa sổ yếu nhất đạt ít nhất mức của cửa sổ yếu nhất theo luật cố định.
4. Độ rộng khoảng và hạn P90 trung vị cùng nằm trong 105% giá trị tương ứng của luật cố định.

### Kết quả Chongqing

Lượt đầu đã in kết quả cửa sổ 1 và 2 trước khi Windows báo thiếu bộ nhớ
ảo ở cửa sổ 3. Lượt hoàn chỉnh lưu tập đầu vào và chạy mỗi cửa sổ trong
một tiến trình riêng với mã và tiêu chí của tag. Khi bootstrap, các kết
quả được đưa vào theo thứ tự cửa sổ 1, 2, 3. Kết quả cửa sổ 1 và 2
khớp số đã thấy ở lượt đầu theo độ chính xác của log. Ba cửa sổ có
29.775, 36.735 và 42.354 đơn, tổng cộng 108.864 đơn và 13.384 cụm
shipper–ngày.

| Tiêu chí đã khóa | Cố định | Trượt 7 ngày | Kết quả của luật trượt |
| --- | ---: | ---: | --- |
| Độ lệch tuyệt đối trung bình khỏi 90% (điểm phần trăm) | 0,77 | 0,94 | Hụt. Chênh +0,17, KTC 95% [−0,07; +0,27] |
| Tỷ lệ trong hạn P90 gộp | 89,33% | 89,06% | Hụt ngưỡng 89,5% |
| Tỷ lệ trong hạn P90 ở cửa sổ yếu nhất | 88,49% | 88,76% | Đạt |
| Độ rộng khoảng và hạn P90 trung vị (phút) | 280,64 và 349,49 | 283,02 và 345,95 | Đạt cả hai giới hạn 105% |

Luật trượt hụt tiêu chí 1 và 2, nên **giữ hiệu chỉnh cố định** cho demo.
Sàn P90 89,5% giới hạn mức đúng hạn tuyệt đối của ứng viên trượt. Luật cố
định trên Chongqing đạt 89,33% P90 và 78,40% độ phủ, dưới cả hai mốc danh
nghĩa. Hiệu chỉnh trượt tăng độ phủ khoảng 80% gộp lên 78,93%, chênh
+0,53 điểm phần trăm với KTC 95% [0,48; 0,59]. Tỷ lệ trong hạn P90 gộp
giảm 0,28 điểm, KTC 95% [−0,33; −0,23]. Các KTC có điều kiện trên mô hình
đã fit và các cửa sổ đã chấm. Hai thành phố dùng cùng nguồn LaDe-D và kỳ
lịch sử gần nhau. Đánh giá cam kết với khách vẫn cần dữ liệu và hạn giao
thực tế. [CSV Chongqing](../../reports/eta/eta_accept_calibration_chongqing.csv)

### Tái lập phép chấm

Tải Parquet từ URL trong cấu hình và đặt vào `debug-logs/eta-calibration-cq/`.
Script kiểm tra SHA-256 trước khi đọc. Môi trường chạy dùng Python 3.12,
pandas 2.3.3, LightGBM 4.7.0 và PyArrow 26.0.1 cho Parquet.

~~~powershell
python -m scripts.experiments.compare_eta_calibration --source debug-logs/eta-calibration-cq/delivery_cq.parquet --study config/prereg-addendum-interval-cq.yaml --output debug-logs/eta-calibration-cq/replication.csv
~~~

Parquet cung cấp cùng trường đầu vào cho `parse_lade_frame`. Đối chứng
giữa hai luật có thể tái lập trên Yantai từ CSV đăng ký bằng cách chạy
script với `--output debug-logs/eta-calibration-yantai.csv`.

## 9. Mô phỏng điều phối theo ca trên Chongqing

Ba luật xếp hạng dùng P50, hạn P90 hiệu chỉnh cố định và
`aoi_recent_avg_min`. Tất cả điểm dùng đặc trưng tại lúc nhận. AOI điền
giá trị thiếu theo trung vị của chính đặc trưng trên tập fit. Mô hình dùng
ba cửa sổ Chongqing của mục 8, huấn luyện trên mẫu đăng ký. Tập chấm điều
phối dùng toàn bộ đơn lưu trữ có nhãn hợp lệ trong các ngày chấm để mô
phỏng tải tại từng điểm quyết định. Những ngày này đã dùng ở đối chứng
hiệu chỉnh, nên kết quả điều phối là một mô phỏng hồi cứu trên Chongqing.

Chốt **10:00, 15:00 và 17:00** theo giờ địa phương. Phân bố được kiểm tra
chỉ từ thời điểm nhận trước khi chấm. Trong các ngày chấm có 50.333 đơn
nhận trong giờ 14, nên lượt giữa ngày được đặt ở 15:00. Mỗi đơn được xét
ở điểm quyết định đầu tiên kể từ lúc nhận, nếu còn mở và chưa đủ 360
phút. Đơn nhận sau lượt 17:00 trong ngày đã quá giới hạn tuổi đơn khi đến
lượt 10:00 hôm sau. Trạng thái giao dựa trên thời điểm sự kiện có trong
LaDe. Nhãn dương là giao hơn 360 phút kể từ lúc nhận.

Mỗi luật chọn cùng số đơn trong ca, bằng 20% số đơn đủ điều kiện và
làm tròn lên. Khi bằng điểm, ưu tiên giờ nhận sớm rồi đến mã đơn. Chỉ số
chính là precision trên toàn bộ lượt theo dõi. Bootstrap ghép cặp lấy lại
toàn bộ ngày trong từng cửa sổ, giữ chung mẫu ngày cho ba luật. Báo cáo
thêm recall, từng cửa sổ và từng giờ quyết định.

Một điểm ML đạt điều kiện khi cận dưới KTC 95% của mức tăng precision so
với AOI đạt ít nhất 3 điểm phần trăm và precision đạt ít nhất AOI ở từng
cửa sổ. Nếu cả hai đạt, chuyển từ P50 sang P90 khi cận trên của chênh lệch
P50 trừ P90 nhỏ hơn 0. Nếu cả hai hụt, chọn mốc AOI. Giới hạn 360 phút
mang tính minh họa trong mô phỏng hồi cứu. Thử ở ca vận hành cần trạng
thái đơn, hạn giao và giới hạn theo dõi thực tế. [Cấu hình replay](../../config/prereg-addendum-dispatch-cq.yaml)

### Kết quả mô phỏng theo ca

Ba cửa sổ có **124.329 đơn đủ điều kiện**, 111 điểm quyết định trong 37
ngày. Mỗi luật chọn cùng **24.910 lượt theo dõi**. Trong tập đủ điều kiện,
22.144 đơn giao hơn 360 phút kể từ lúc nhận.

| Phạm vi | Lượt theo dõi | Precision P50 | Precision P90 cố định | Precision AOI |
| --- | ---: | ---: | ---: | ---: |
| Gộp | 24.910 | 38,64% | **39,90%** | 36,04% |
| 10:00 | 7.392 | **67,70%** | 63,30% | 59,27% |
| 15:00 | 12.912 | 29,84% | **33,10%** | 28,76% |
| 17:00 | 4.606 | 16,67% | **21,39%** | 19,15% |

Theo tiêu chí đã khóa, chọn **P90 cho mô phỏng gộp**. P90 cao hơn AOI ở
cả ba cửa sổ, với chênh precision gộp **+3,86 điểm phần trăm** và KTC 95%
**[+3,34; +4,39]**. P50 cao hơn AOI +2,60 điểm, KTC [+2,06; +3,19], nên
cận dưới hụt ngưỡng +3. Chênh P50 trừ P90 là −1,26 điểm, KTC
[−1,87; −0,62]. P90 chọn được 9.938 đơn vượt mốc so với 8.977 của AOI,
tăng 961 đơn ở cùng ngân sách theo dõi. Recall tương ứng là 44,88% và
40,54%. [CSV kết quả theo cửa sổ và giờ](../../reports/eta/eta_dispatch_replay_chongqing.csv)

P90 chọn ít hơn P50 325 đơn vượt mốc ở 10:00, nhiều hơn 421 ở 15:00 và
217 ở 17:00. Hai lượt sau chiếm 70,3% ngân sách nên P90 dẫn khi gộp.
Nếu giữ nguyên chênh lệch precision ở lượt sáng và ở nhóm hai lượt sau,
kết quả gộp đảo chiều khi tỷ trọng lượt sáng vượt khoảng 45,3%, so với
29,7% đang quan sát. Đây là phép tính độ nhạy theo cơ cấu lượt theo dõi
trên các ngày đã chấm. Khác biệt về tỷ lệ trễ theo giờ cũng ảnh hưởng đến
precision thô. Giữ P90 làm mặc định cho demo. Chuyển luật theo ca cần
dữ liệu mới vì ưu thế từng giờ đã được xem.

Khi đối chiếu 86.451 khóa đơn và thời điểm nhận chung với phép chấm ở mục 8,
hạn P90 hiệu chỉnh trùng từng giá trị trong checkpoint của hai phép chấm.
Tệp Parquet nguồn khớp SHA-256 đã đăng ký. Đối chiếu giờ nhận và giờ giao
trên các ngày chấm xác nhận 124.329 đơn đủ điều kiện và nhãn vượt mốc
khớp checkpoint. Mô phỏng đo số đơn vượt mốc được chọn vào danh sách.
Hiệu quả can thiệp cần kết quả từ điều phối thực tế.

### Kiểm toán số đếm và độ nhạy

[CSV theo điểm quyết định](../../reports/eta/eta_dispatch_replay_chongqing_decisions.csv)
ghi số đơn đủ điều kiện, số lượt theo dõi và số đơn vượt mốc mỗi luật chọn
được. Bốn cột `aoi_tied*` ghi số đơn bằng điểm tại ngưỡng AOI, số đơn
vượt mốc trong nhóm này, số suất đã lấy từ nhóm và số lần trúng trong các
suất đó. File chỉ chứa số đếm theo lượt. Lệnh sau dựng lại số liệu theo
cửa sổ, theo giờ, KTC ghép cặp và lựa chọn P90 từ các số đếm đã công bố.

~~~bash
python -m scripts.experiments.audit_eta_dispatch_replay
~~~

- Phá hòa ảnh hưởng đến ranh giới chọn AOI ở 48/111 lượt, với 265 đơn
  thuộc các nhóm bằng điểm bị chia tại ranh giới. Precision AOI là
  36,0377%. Nếu phá hòa đều ngẫu nhiên trong các nhóm đó, kỳ vọng là
  36,0319%. Ưu tiên đơn nhận sớm giúp AOI khoảng 0,006 điểm phần trăm
  trong replay này.
- Lần lượt bỏ từng ngày cho mức tăng P90 so với AOI từ +3,78 đến +3,96
  điểm, sai số chuẩn jackknife 0,283 điểm. KTC thăm dò lấy lại khối ngày
  liên tiếp có nối vòng trong từng cửa sổ là [+3,41; +4,31] với khối 3
  ngày và [+3,48; +4,27] với khối 7 ngày. Hai phép này đều dùng lại 37
  ngày đã chấm, mỗi cửa sổ chỉ có 12–13 ngày. Chênh lệch giữa các ngày
  tại site mới vẫn cần đo riêng. [Bootstrap theo khối có nối vòng](https://statistics.stanford.edu/technical-reports/circular-block-resampling-procedure-stationary-data)

### Tái lập replay

Dùng PyArrow để đọc tệp Chongqing đã xác minh ở mục 8. Mốc
`eta-dispatch-cq-v1` chốt mã, lịch và tiêu chí tại `857ff38` trước khi chấm.
Bước `prepare` dựng dữ liệu cho ba cửa sổ. Mỗi lệnh `fit` chạy một cửa sổ
trong tiến trình riêng và lưu dự đoán theo đơn ở thư mục làm việc. Sau
khi cả ba lệnh hoàn tất, `summarize` xuất bảng tổng hợp.

~~~powershell
$replay = "debug-logs/eta-dispatch-cq-luot-moi"
python -m scripts.experiments.run_eta_dispatch_replay --work-dir $replay prepare --source debug-logs/eta-calibration-cq/delivery_cq.parquet
python -m scripts.experiments.run_eta_dispatch_replay --work-dir $replay fit --window 1
python -m scripts.experiments.run_eta_dispatch_replay --work-dir $replay fit --window 2
python -m scripts.experiments.run_eta_dispatch_replay --work-dir $replay fit --window 3
python -m scripts.experiments.run_eta_dispatch_replay --work-dir $replay summarize --output debug-logs/eta-dispatch-cq-replication.csv
python -m scripts.experiments.audit_eta_dispatch_replay --work-dir $replay --decisions debug-logs/eta-dispatch-cq-replication-decisions.csv
~~~

## 10. Thiết kế thử nghiệm chạy bóng tại một điểm vận hành

So sánh ba luật trên cùng dữ liệu của một điểm vận hành mới. **S** dùng
P50 ở lượt đầu theo lịch mỗi ngày và P90 hiệu chỉnh cố định ở các lượt
sau. **A** dùng P90 hiệu chỉnh cố định suốt ngày. Đối chứng dùng AOI.
Khóa mô hình, lịch ca, xử lý thiếu điểm và tiêu chí trước ngày bắt đầu.
Tám tuần là thời lượng dự kiến. Cần ước lượng công suất kiểm định từ
lượng đơn, năng lực theo dõi và biến động theo ngày tại điểm vận hành để
chốt thời lượng.

### Dữ liệu cần ghi

| Nguồn | Trường tối thiểu |
| --- | --- |
| Sự kiện đơn | Mã đơn, giờ nhận, giờ giao thành công, thời điểm hệ thống nhận từng sự kiện, trạng thái hủy hoặc hoàn. |
| Cam kết giao | Hạn giao theo đơn, phiên bản cam kết và thời điểm hệ thống biết phiên bản đó. |
| Dự đoán lúc nhận | Điểm P50, P90 cố định, AOI, phiên bản mô hình và thời điểm ghi điểm. |
| Điểm quyết định | Ngày giờ bắt đầu ca theo giờ địa phương, số lượt có thể theo dõi và tập đơn hệ thống nhìn thấy tại giờ đó. |

Mỗi lượt xét đơn hệ thống mới nhận biết kể từ lượt trước, còn mở và có
hạn giao sau giờ quyết định theo phiên bản đang hiệu lực lúc đó. Ghi
snapshot và khóa theo mã đơn, giờ quyết định. Mỗi đơn đủ điều kiện được
xếp đúng một lượt. Lưu điểm tại lúc nhận và dùng điểm đã có khi tới ca.
Ghi riêng số đơn thiếu hạn hoặc thiếu điểm.

Khi hạn thay đổi theo đơn, ba luật xếp giảm dần theo **giờ nhận + số phút
dự báo − hạn giao cam kết**, sau khi quy đổi về cùng đơn vị. Với AOI,
dùng số phút từ mốc AOI. Phép trừ đưa thời gian còn lại đến hạn vào ưu
tiên theo dõi. Ngân sách chung mỗi lượt bằng giá trị nhỏ hơn giữa
`ceil(0.20 × số đơn đủ điều kiện)` và sức chứa thực tế. Hòa điểm thì
ưu tiên giờ nhận sớm rồi tới mã đơn.

Giữ kết quả xếp hạng ẩn với điều phối viên. Chấm nhãn trễ khi chưa có
giao thành công vào hoặc trước hạn được ghi tại điểm quyết định. Chốt
trước cách xử lý hủy, hoàn và đơn mất dấu. Đóng nhãn sau khi hạn của các
đơn trong kỳ đã qua và đã đủ thời gian tiếp nhận sự kiện giao đến muộn.

### Quy tắc đọc kết quả đề xuất

Chỉ số chính là số đơn trễ chọn trúng trên 100 lượt theo dõi, tính gộp
trên cùng ngân sách của ba luật. Bootstrap ghép cặp theo ngày quyết định,
phân tầng trong các khối 4 tuần được định trước. Đọc quyết định theo thứ tự.

1. Chọn S khi cận dưới KTC 95% của S − A đạt +0,5 điểm, cận dưới của
   S − AOI đạt +3 điểm và S đạt ít nhất A trong từng khối.
2. Nếu S hụt điều kiện trên, chọn A khi cận dưới của A − AOI đạt +3 điểm.
3. Dùng AOI khi cả hai cận dưới so với AOI đều hụt +3 điểm.
4. Nếu S đạt ngưỡng so với AOI nhưng hụt tiêu chí khác và A hụt ngưỡng
   so với AOI, ghi kết quả chưa đủ điều kiện chọn luật ML và giữ quy
   trình hiện hành của điểm vận hành.

Các ngưỡng này là đề xuất để khóa trước khi thu kết quả. LaDe ghi thời
điểm nhận và giao. Chạy bóng theo thiết kế trên cần thêm hạn giao theo
đơn, thời điểm hệ thống thấy sự kiện và năng lực theo dõi của ca.
