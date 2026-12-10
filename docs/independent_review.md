# Rà soát độc lập Lakehouse-LaDe V3

Đối chiếu ngày 06/12/2026 trên nhánh `feature/eta-interval-demo`, từ commit
`5af004b60666dc18f1bdfabce1d2cfd533eec0c1`. Yêu cầu remediation ghi nhận
reviewer kết luận *READY WITH MINOR FIXES* trong phạm vi manifest, fixture
batch, replay, tính năng ETA, số liệu Dashboard và mô phỏng điều phối.
Biên bản nhận được tóm tắt các phép đo. Script, log gốc và khóa của 3.728
truy vấn từ lượt review đó chưa có trong hồ sơ đã kiểm tra. Các phép đối
chứng dưới đây nêu riêng nguồn và phạm vi. [Draft PR #1](https://github.com/kOanhNe/Lakehouse-LaDe/pull/1)

## Source đã nghiệm thu

**CONFIRMED.** `dashboard/insights.py` trong workspace, bản `clean-source`
của Final Acceptance, container Dashboard và image `lade-accept-dashboard:final`
có cùng 5.330 byte, gồm 71 dòng kết thúc CRLF và 29 dòng kết thúc LF.
`final_source_manifest.json` ghi SHA-256 trực tiếp trên bản byte này.

| Nguồn | Byte | SHA-256 trên byte gốc |
| --- | ---: | --- |
| Manifest, workspace, `clean-source`, `/app/insights.py` và image | 5.330 | `06f099cfdcb524fb24ae8c3956b4c718ccbb509e8b2e61a4608807b11d2513b7` |
| Nội dung blob tại `5af004b` | 5.259 | `f3a62ac598f2b2242ddf0a61984d4aa93ca729b3cef594db6cc7d4fa12346092` |

Thay CRLF bằng LF cho kết quả byte giống hệt blob Git ở cả bốn bản sao.
`git ls-files --eol` báo `i/lf w/mixed`, `git check-attr text eol` báo
`unspecified` và `core.autocrlf` là `true` từ `D:/Git/etc/gitconfig`.
Lịch sử gần nhất của file gồm `58e8052`, `f703a68` và `9b7d3d2`. Git blob
OID `f0ed110e9d96ae9b52ffc3f9606b767c733b8392` nhận dạng đối tượng Git.
Bản so sánh byte lưu ở `manifest-insights.json` trong hồ sơ review.

143 file trong `clean-source` khớp checksum của manifest gốc. Trước
remediation, ba thay đổi từ bước chuẩn bị release đã có trong `5af004b`
gồm `.gitattributes`, `README.md` và `docs/demo_guide.md`. Remediation
chỉnh fixture test batch, thêm script đối chứng và tài liệu này. Manifest
cũ giữ SHA-256 `e9a79f6b7a85c161fc7bd24ee1bfecde0fec52395fd4eb2e1bff02f16e327e19`.
Checksum toàn bộ file sau sửa và trạng thái đối chiếu nằm trong
`reports/v3/independent-review/review-source-manifest.json`.

```powershell
git log -3 --follow -- dashboard/insights.py
git ls-files --eol -- dashboard/insights.py
git check-attr text eol -- dashboard/insights.py
git config --show-origin --get core.autocrlf
```

## Fixture integration batch

**FIXED.** Fixture từng đọc `os.environ["PREFECT_API_URL"]` và có thể lỗi
`KeyError` khi chưa cấu hình. Fixture hiện trả lý do skip khi thiếu URL,
PySpark hoặc Prefect. Khi có URL và dependency, kiểm tra `/health` vẫn
bắt buộc. Lượt thử với `http://127.0.0.1:1/api` trả `URLError` do kết nối
bị từ chối, kết quả là một lỗi setup và mã thoát 1. Các assertion batch
và phạm vi kiểm thử giữ nguyên. [Fixture integration](../tests/test_lakehouse_integration.py#L14)

## Đối chiếu các phát hiện của reviewer

| Phát hiện | Kết quả đối chiếu |
| --- | --- |
| Replay 24 giờ và 7 giờ khớp trên 20 ngày | **REPORTED ONLY** cho con số 20 ngày vì thiếu khoảng ngày và log gốc. **CONFIRMED** trên CSV Yantai từ sự kiện đầu `2022-05-01T07:34:00` tới cutoff `2022-05-03T00:00:00` giờ Yantai. Hai cách chia 2 và 6 batch đều khớp đủ 3.557 sự kiện Bronze và 1.789 dòng Silver, gồm 1.768 đã giao và 21 đang mở. |
| 21 feature khớp trên 3.728 truy vấn | **CONFIRMED** trên 4.075 truy vấn tự dựng. **REPORTED ONLY** cho tập 3.728 truy vấn. Phép đối chứng lọc từng nhóm lịch sử và tính trung bình trực tiếp, so 21 cột khóa theo mã đơn với builder sản xuất (`atol=1e-8`, `rtol=1e-10`). Giá trị thiếu trùng vị trí. |
| Che 383–573 lượt giao tương lai | **CONFIRMED** về tính bất biến trên các mốc kiểm tra. **REPORTED ONLY** cho dải gốc vì thiếu danh sách cutoff và truy vấn của reviewer. |
| 295/372 đơn bật cờ `late_risk` | **CONFIRMED** bằng join Prediction Log với Evaluation của Operations. 295 đơn chiếm 79,30% nhóm đã ghi dự đoán. |
| Precision 40,5% và tỷ lệ trễ nền 32,8% | **NOT REPRODUCED** trên nhóm 372 đơn nghiệm thu. Count thực tế cho precision 35,93% và tỷ lệ nền 29,30%. Thiếu bằng chứng để xác định nhóm dùng cho các tỷ lệ báo cáo. |
| P90 chưa chứng minh vượt P50 hoặc AOI trên 12 ngày Yantai | **DOCUMENTED LIMITATION**. Phép thử 12 ngày độc lập với cùng ngân sách cho khoảng tin cậy của hai so sánh với P90 đều chứa 0. Tập truy vấn và phép lấy mẫu gốc của reviewer ở mức **REPORTED ONLY**. |

Tại ba mốc ngày 13/09/2022, giữ các đơn nhận trước cutoff rồi che thời
điểm giao, thời lượng và GPS giao của lượt giao từ cutoff trở đi. Sau khi
dựng lại, 21 cột khớp chính xác trên toàn bộ các đơn nhận trước từng mốc.
[Builder](../src/eta/features.py#L195) · [Script đối chứng](../scripts/checks/verify_independent_review.py)

| Mốc giờ Yantai | Lượt giao bị che | Dòng feature đối chiếu | Kết quả |
| --- | ---: | ---: | --- |
| 10:00 | 383 | 151.316 | Khớp |
| 12:00 | 610 | 151.750 | Khớp |
| 13:00 | 525 | 151.808 | Khớp |

### Cờ trễ và ngân sách theo dõi

Mốc demo 10:00 ngày 13/09 có 383 đơn còn mở. Có 11 đơn đã qua hạn minh họa
360 phút và 372 đơn được ghi dự đoán. Sau khi giao, đủ 372 dòng có nhãn.
`late_risk` bật khi hạn P90 hiệu chỉnh vượt 360 phút kể từ lúc nhận.
Nhãn trễ dùng thời lượng thực tế **lớn hơn** 360 phút. Trong số 372 đơn,
109 đơn trễ theo định nghĩa này. Danh sách theo dõi dùng xếp hạng P90 và
ngân sách tối đa 20% làm tròn lên, giới hạn 20 đơn trong lượt demo.
[Cờ từ hạn P90](../src/eta/intervals.py#L69) · [Chọn ứng viên và xếp hạng](../src/lakehouse/dispatch.py#L20) · [Nhãn Evaluation](../src/lakehouse/delivery_operations.py#L51)

| Quy tắc tại mốc demo | Chọn | TP | FP | FN | TN | Precision | Recall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Toàn bộ cờ `late_risk` | 295 | 106 | 189 | 3 | 74 | 35,93% | 97,25% |
| Danh sách theo dõi 20 đơn của demo | 20 | 20 | 0 | 89 | 263 | 100,00% | 18,35% |

Tỷ lệ trễ nền `109 / 372 = 29,30%`. Cờ rộng hơn số lượt điều phối có thể
theo dõi, nên độ chọn lọc thấp. Kết quả 20/20 thuộc một ca đã xem, với
recall 18,35%. Cờ trễ biểu thị hạn dự báo vượt mốc minh họa. Quyết định
đơn nào thật sự trễ chỉ có sau khi biết kết quả giao.

### Đối chứng xếp hạng 12 ngày Yantai

Mỗi ngày từ 13 đến hết 24/09/2022, lấy danh sách lúc 10:00 giờ Yantai,
gồm đơn đã nhận từ khi model có sẵn, còn mở và chưa qua 360 phút. Mọi
chính sách dùng đúng 4.075 đơn, 1.330 nhãn trễ (32,64%) và tổng cộng 240
lượt theo dõi. Dùng dự đoán P50 và hạn P90 hiệu chỉnh đã lưu của Phase 1.
Đối chứng AOI là thời lượng trung bình của đơn cùng AOI đã giao trong 28
ngày trước lúc nhận, điền thiếu bằng median học trên train. Điểm giảm dần,
đồng điểm xử lý theo giờ nhận rồi mã đơn. Dữ liệu dùng chung khóa mã đơn
và giờ nhận, với nhãn được đính sau khi lập tập ứng viên.

| Điểm dùng để xếp | TP | FP | FN | TN | Precision | Recall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| P50 | 223 | 17 | 1.107 | 2.728 | 92,92% | 16,77% |
| Hạn P90 hiệu chỉnh | 213 | 27 | 1.117 | 2.718 | 88,75% | 16,02% |
| AOI 28 ngày | 205 | 35 | 1.125 | 2.710 | 85,42% | 15,41% |

Bootstrap ghép cặp lấy mẫu lại **nguyên ngày quyết định**, 2.000 lần,
seed 2022. Mỗi lượt dùng cùng các ngày và ngân sách cho ba chính sách.
CI 95% lấy phân vị 2,5% và 97,5% của chênh precision gộp, tính theo điểm
phần trăm. P50 − P90 là +4,17 (CI −1,25 đến +11,25). P90 − AOI là +3,33
(CI −4,59 đến +10,43). P50 − AOI là +7,50 (CI +2,08 đến +13,33). Hai
khoảng liên quan đến P90 chứa 0. Các số này mô tả cửa sổ phát triển đã dùng.
Thứ tự P90 của bản demo giữ nguyên. [Bootstrap ghép ngày](../scripts/experiments/run_eta_dispatch_replay.py#L140)

## Ba MAE cần phân biệt

**CONFIRMED.** Batch dùng `protocol_b_queue_history`, `split=validation`,
`evaluation_scope=rolling_validation`. Cohort lịch sử có nhãn hợp lệ,
lấy mẫu tối đa 12 truy vấn mỗi shipper-ngày với seed lấy mẫu 42. Cửa sổ
Yantai từ 13/09/2022 đến trước 25/09/2022 có 7.610 nhãn hợp lệ mỗi seed.
CSV benchmark ghi 80.371 dòng fit và 9.766 dòng calibration ở cửa sổ này.
MAE của cả ba seed khớp readback MySQL tới độ chính xác của CSV. Đối chiếu
dựa trên code tạo cohort, mốc ngày, số nhãn, seed và metric tổng hợp.
[Builder Protocol B](../src/eta/dataset.py#L191) · [CSV benchmark](../reports/eta/eta_accept_benchmark_rolling.csv#L35)

| Nguồn | Seed | MAE (phút) | Cách tính |
| --- | --- | ---: | --- |
| Tóm tắt notebook batch | 42 | 107,25 | `validation_mae` lấy phần tử đầu của `metrics` |
| Batch Dashboard | 42, 43, 44 | 107,62 | Trung bình 107,25274975, 107,81649903 và 107,79969894 trong cùng cửa sổ. Thẻ hiển thị **1 giờ 48 phút**. |
| Phase 1 V3 | 42 | 94,85 | P50 trên 12.504 nhãn hợp lệ từ 12.519 dự đoán trong cửa sổ phát triển V3. |
| Operations | 42 | 140,09 | P50 đã ghi trong Prediction Log của 372 đơn còn mở tại mốc demo, đối soát sau giao. |

Lượt batch `ebd1fee48be74dd5a3ab18366e350fb5` có trạng thái `COMPLETED`,
stage `serving`, Prefect run `bd0534df-c365-4638-afd8-7a4f764696f4`.
`eta_safe_metrics` lưu cả ba dòng cùng run ID. Dashboard chọn cùng cohort,
lấy trung bình và làm tròn đến phút. [Notebook 06](../notebooks/06_eta_accept.ipynb#L590) · [Chọn cửa sổ](../dashboard/insights.py#L84) · [Thẻ MAE](../dashboard/app.py#L324) · [Làm tròn](../dashboard/app.py#L102)

## Hồi quy và cách tái lập

| Kiểm tra mới | Môi trường và kết quả |
| --- | --- |
| Non-integration | 72 đạt, 6 ngoài marker, 131,68 giây. Docker Jupyter, Python 3.11, Spark với Delta 3.3.2. |
| Integration | 6 đạt, 72 ngoài marker, 914,72 giây. Jupyter kết nối Prefect, MinIO và MySQL thật. Gồm cả hai ca batch trong bảng dưới. |
| Thiếu `PREFECT_API_URL` và thiếu PySpark | Hai lượt trên `.venv` Windows, mỗi lượt 2 skip với lý do tương ứng. |
| Prefect đã cấu hình nhưng không kết nối được | Một lỗi setup `URLError` đúng kỳ vọng trên Jupyter, 1 ca ngoài `-k`. |
| Streamlit AppTest | Đọc MySQL thật của lượt nghiệm thu, kiểm tra MAE và số đơn. Hai mốc Operations hiện 383/372/20 trước giao và 0/0/0 ở mốc cuối. Tra mã `2707255` và kiểm tra đủ bốn mốc vòng đời. |
| Schema và Compose | Cả hai lệnh dưới đây thoát 0. |

| Hai ca batch có fixture thay đổi | Kết quả |
| --- | --- |
| `test_prefect_reruns_after_partial_serving_failure` | Đạt. Lỗi serving giữa chừng lộ trạng thái thất bại, lần chạy tiếp theo xác nhận được batch và bảng phục vụ. [Test](../tests/test_lakehouse_integration.py#L108) |
| `test_mysql_lock_loss_is_visible_and_next_attempt_recovers` | Đạt. Mất khóa MySQL dẫn đến trạng thái gián đoạn, lần chạy tiếp theo lấy được khóa. [Test](../tests/test_lakehouse_integration.py#L197) |

```powershell
.venv/Scripts/python.exe -m scripts.checks.validate_schema
docker compose config --quiet
.venv/Scripts/python.exe -m scripts.checks.verify_independent_review --evidence reports/v3/defense-evidence --model debug-logs/v3/final-acceptance/clean-source/reports/v3/final-models/eta_model.json --output reports/v3/independent-review
```

Trong Jupyter với CSV nguồn, Delta/Hadoop/JDBC jar và các dịch vụ
Prefect, MinIO, MySQL đã cấu hình, dùng các lệnh kiểm thử sau. Bộ test
tích hợp tự dùng tên bảng và namespace cô lập.

```bash
pytest -p no:cacheprovider -m "not integration" -q --tb=short --junitxml /evidence/jupyter-unit.xml
PREFECT_API_URL=http://127.0.0.1:1/api pytest -p no:cacheprovider -m integration tests/test_lakehouse_integration.py -k mysql_lock_loss -q --tb=short --junitxml /evidence/unavailable-prefect.xml
pytest -p no:cacheprovider -m integration -q --tb=short --junitxml /evidence/integration.xml
```

Phép replay dưới đây dùng cùng nguồn và cutoff với hai thư mục Delta
riêng. `--verify` đối chiếu cả hai chiều với replay toàn bộ sự kiện trước
cutoff, gồm Bronze Events và Silver Order State. Dùng thư mục mới khi
đổi độ dài batch. [Kiểm tra tất cả các dòng](../src/lakehouse/replay.py#L203)

```bash
python -m lakehouse.replay --source data/delivery_yt.csv --warehouse /tmp/review-24h --until 2022-05-03T00:00:00 --batch-hours 24 --verify
python -m lakehouse.replay --source data/delivery_yt.csv --warehouse /tmp/review-7h --until 2022-05-03T00:00:00 --batch-hours 7 --verify
```

Hồ sơ mới nằm ở `reports/v3/independent-review/`, ngoài staging của Git.
`yantai-operations-audit.json` và `yantai-dispatch-by-day.csv` giữ số liệu
đối chứng. `replay-parity.json`, `dashboard-readback.json`, các JUnit XML
và checksum giữ kết quả xác minh. SHA-256 của CSV Yantai, cấu hình Phase 1,
`eta_model.json`, `predictions.csv` và `summary.json` khớp hồ sơ đã khóa.
Các báo cáo nghiệm thu cũ vẫn là hồ sơ lịch sử.

## Giới hạn giữ nguyên

- Mốc 360 phút thuộc mô phỏng LaDe. Dữ liệu thiếu SLA cam kết và kết quả
  can thiệp điều phối, nên chưa đo được tác dụng giảm trễ thực tế.
- P90 trên Yantai là cách trình bày demo. Kết quả Chongqing giới hạn ở
  mô hình huấn luyện lại theo lịch sử và quy tắc chấm của thành phố đó.
  [Phạm vi Chongqing](eta/analysis_limits.md#9-mô-phỏng-điều-phối-theo-ca-trên-chongqing)
- Bằng chứng bất biến áp dụng cho 21 feature V3 trong phép thử đã nêu.
  Protocol P gốc vẫn dùng tốc độ toàn file và tập pending lọc theo nhãn.
  Đây là kết quả tái lập ngoại tuyến. Protocol B batch, Phase 1 V3 và
  Operations dùng quy tắc chọn mẫu riêng. [Kiểm kê leakage](eta/leak_inventory.md)
- Yantai rolling development và kỳ tháng 10 đều đã được xem trong nghiên
  cứu. Dữ liệu hiện có chưa cung cấp holdout độc lập mới.
- Chưa benchmark ở quy mô 1 triệu hoặc 10 triệu đơn. Replay và điều phối
  đủ để trình bày trên dữ liệu lịch sử đã kiểm thử.

**READY TO MERGE FOR DEMO** cho bản remediation trong workspace. Draft PR
#1 hiện trỏ tới commit gốc được review.
