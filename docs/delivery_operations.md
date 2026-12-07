# Phase 3 · Nghiệm thu điều phối giao hàng

Phase 3 dùng [mô hình ETA đã khóa](eta/phase1_ml_correctness.md) và
[checkpoint incremental](incremental_etl.md) để theo dõi một đơn từ lúc
nhận đến lúc đối soát. Trước phase này, snapshot chỉ giữ danh sách đề
xuất của mốc hiện tại. Khi đơn đã giao biến mất khỏi danh sách, luồng
chưa có dòng dự đoán gốc để đối chiếu với giờ giao thực tế.

## Luồng dữ liệu

| Bước | Đầu vào | Đầu ra |
| --- | --- | --- |
| Prefect replay | CSV LaDe, checkpoint và mốc muốn tiến tới | Bronze Events và Silver Order State trên Delta, checkpoint cục bộ ghi mốc đã hoàn tất |
| Suy luận | Đơn đang mở trong Silver, artifact và báo cáo Phase 1, hạn mô phỏng | Delta `prediction_log` với một dự đoán gốc cho mỗi mã đơn trong namespace |
| Đối soát | Dự đoán đã ghi, sự kiện giao đã quan sát, nhãn thời lượng dương | Delta `delivery_evaluation` với thời lượng, sai số P50, độ phủ, đúng hạn P90 và trạng thái trễ theo mốc mô phỏng |
| Công bố | Silver và hai bảng Delta tại cùng mốc | `order_lifecycle.csv` và `dispatch_snapshot.json` chứa tổng hợp, danh sách ưu tiên và SHA-256 của CSV |
| Tra cứu Streamlit | Snapshot, checkpoint và mã đơn | Timeline nhận, ghi dự đoán, giao và đối soát, cùng ETA gốc và thời lượng thực tế nếu có |

MinIO chứa các bảng Delta qua S3A. Thư mục checkpoint lưu trạng thái và
tệp đọc cho Streamlit. Luồng Prefect `delivery-operations-replay` chạy
task replay hiện có rồi gọi task công bố ở đúng mốc vừa hoàn tất.

## Quy tắc thời gian và chạy lại

- Các mốc dùng giờ Yantai (`Asia/Shanghai`) và mốc replay là cận trên
  mở. Sự kiện mang đúng timestamp mốc chỉ xuất hiện khi tiến sang mốc
  sau. `query_ts` là giờ nhận dùng để dựng feature từ những gì đã biết
  lúc đó. `issued_at` là mốc replay thực sự ghi dự đoán trong mô phỏng.
- Đơn đủ điều kiện còn mở, có shipper, nhận từ lúc mô hình khả dụng và
  còn thời gian tới hạn mô phỏng. Log ghi mọi đơn đủ điều kiện. Danh
  sách theo dõi dùng dự đoán đã ghi, xếp hạn P90 hiệu chỉnh giảm dần,
  rồi giờ nhận và mã đơn. Ngân sách là giá trị nhỏ hơn giữa số lượt
  của ca và 20% số đơn đủ điều kiện làm tròn lên.
- Hai bảng đặt thuộc tính Delta `delta.appendOnly=true`. `MERGE` chỉ
  thêm khóa chưa có. Mỗi dòng dự đoán mang checksum nguồn, checksum mô
  hình, ba phân vị gốc, khoảng 80% và hạn P90 đã hiệu chỉnh. Namespace
  được gắn với mô hình và hạn mô phỏng khi có dự đoán đầu tiên. Hãy
  dùng checkpoint mới nếu muốn chạy tổ hợp mô hình hoặc hạn khác.
- Chỉ đối soát khi giờ giao đã qua mốc quan sát, nhãn dương và giờ giao
  ở hoặc sau lúc ghi dự đoán theo quy tắc cận mở. `evaluated_at` là
  mốc công bố đối soát đầu tiên. Tách số dự đoán đã đối soát, còn chờ
  giao và đã đóng nhưng chưa đối soát. MAE, độ phủ và tỷ lệ đúng hạn
  P90 dùng mẫu số là các dự đoán đã đối soát.
- Khóa checkpoint giữ một lượt ghi tại một thời điểm. Nếu dừng sau
  khi ghi log, chạy lại cùng mốc sẽ dùng các dự đoán đã có và hoàn
  tất phần còn dở. Snapshot được ghi sau CSV. Dashboard kiểm tra
  mốc, nguồn, namespace và checksum khi tra cứu, đồng thời ẩn kết
  quả nếu replay đang ghi dở hoặc đã tiến qua mốc công bố.

## Chạy lại

Sau khi Spark, Prefect và MinIO sẵn sàng, nạp artifact V3 đã khóa và
chạy demo hai mốc vào thư mục mới. Dùng `predictions.csv` đi kèm để
đối chiếu với các phân vị đã công bố. [Chuẩn bị artifact](ml_hand_calculation.md#chạy-từ-clone-mới)

```powershell
docker compose exec -T jupyter python -m scripts.checks.verify_delivery_operations --models reports/v3/refactor/frozen-model --output reports/v3/phase3-rerun --minio-prefix s3a://lakehouse/v3-operations-verification
```

Để chạy từng mốc và xem trong trang **Điều phối mô phỏng** với cấu
hình Compose mặc định, dùng checkpoint mới tại `reports/v3/replay`.
Giữ cùng đường dẫn checkpoint và prefix cho lần tiến mốc.

```powershell
docker compose exec -T jupyter python -m pipeline.delivery_operations_flow --source data/delivery_yt.csv --warehouse reports/v3/replay --models reports/v3/refactor/frozen-model --until 2022-09-13T10:00:00 --batch-hours 2400 --minio-prefix s3a://lakehouse/v3-operations --verify
docker compose exec -T jupyter python -m pipeline.delivery_operations_flow --source data/delivery_yt.csv --warehouse reports/v3/replay --models reports/v3/refactor/frozen-model --until 2022-11-05T22:31:01 --batch-hours 2400 --verify
```

Có thể mở lại kết quả đã lưu ở cổng Streamlit khi cổng 8501 đang trống.

```powershell
docker compose run --rm --no-deps --service-ports -e V3_REPLAY_DIR=/reports/v3/phase3-rerun/replay dashboard
```

## Demo trên CSV Yantai

Hai lượt Prefect chạy trên MinIO ngày 03/12/2026, theo cùng checkpoint
S3A `replay-efac1f0024014070850038eeaef0f0e7`. Nguồn có SHA-256
`aa5bca7fdaa8c89d4ab50a2ed2b94fb09f608acc49fc1108a1a612e9c0f5a7ad`.
Artifact Phase 1 seed 42 có SHA-256
`19f593445011b4a4f686e4f3ca7eb5ef8d90e5f04a0f9d8cebe595b6253e07ea`.

| Chỉ số | 13/09/2022 10:00:00 | 05/11/2022 22:31:01 |
| --- | ---: | ---: |
| Sự kiện đã replay | 302.249 | 412.862 |
| Đơn mở | 383 | 0 |
| Đơn được đề xuất theo dõi | 20 | 0 |
| Dự đoán trong log | 372 | 372 |
| Chờ giao | 372 | 0 |
| Đã đối soát | 0 | 372 |
| MAE P50 (phút) | — | 140,09 |
| Độ phủ khoảng 80% | — | 76,08% |
| Trong hạn P90 hiệu chỉnh | — | 91,13% |

Đọc lại hai bảng Delta trực tiếp từ MinIO. Toàn bộ 372 dòng log giống
nhau giữa hai mốc. Sáu giá trị ETA của từng đơn khớp CSV Phase 1 theo mã
đơn và giờ nhận. Mỗi dòng đối soát ghép với một dự đoán gốc và đến sau
khi sự kiện giao đã được nhìn thấy.

Chạy lại mốc cuối qua Prefect thực hiện 0 batch replay. Phiên bản
Delta của cả hai bảng vẫn là 1 và SHA-256 của CSV tra cứu trùng với
lượt trước.

| Mốc của đơn `2707255` | Kết quả |
| --- | --- |
| 13/09/2022 09:52 | Nhận đơn ở vùng 140. |
| 13/09/2022 10:00 | Chưa có giờ giao. Ghi P50 1.396,61 phút, khoảng 80% 392,55–3.631,49 phút và hạn P90 3.644,05 phút. |
| 14/09/2022 18:17 | Sự kiện giao, thời lượng 1.945 phút. |
| 05/11/2022 22:31:01 | Đối soát đúng dự đoán trên. Sai số tuyệt đối 548,39 phút và thực tế nằm trong khoảng 80%. |

Các tệp đầu ra thực tế nằm trong `reports/v3/phase3-verification/`.

| Tệp | Nội dung |
| --- | --- |
| `demo_verification.json` | Mốc, checksum, ID của hai flow và số đối soát |
| `demo_before.json`, `demo_after.json` | Kết quả đầy đủ từng lượt Prefect và snapshot |
| `prediction_log.csv`, `delivery_evaluation.csv` | Hai bảng Delta đọc lại từ MinIO, mỗi bảng 372 dòng |
| `example_lifecycle.csv` | Cùng đơn trước và sau khi quan sát giao hàng |
| `dashboard_verification.json` | Kết quả Streamlit AppTest trên hai snapshot thực tế |
| `rerun_verification.json` | ID flow, phiên bản Delta trước/sau và checksum CSV khi chạy lại mốc cuối |

## Kiểm thử nghiệm thu

```powershell
.venv/Scripts/python.exe -m pytest -m "not integration" -q
docker compose exec jupyter python -m pytest -m "not integration" -q
docker compose exec jupyter python -m pytest -m integration tests/test_lakehouse_integration.py -q
docker compose exec jupyter python -m pytest -m integration tests/test_replay_integration.py tests/test_incremental_services.py tests/test_delivery_operations.py -q
```

Kết quả hồi quy mới nhất theo môi trường được ghi trong
[trạng thái triển khai](implementation_status.md#kiểm-thử).

| Điều kiện nghiệm thu | Kiểm tra đã chạy |
| --- | --- |
| Dự đoán trước khi nhìn thấy kết quả giao | Demo Yantai ghi 372 dự đoán khi còn mở. Integration giữ sự kiện giao đúng cutoff ngoài lượt đầu. |
| Log bất biến và phục hồi được | Test Prefect/MinIO chèn lỗi sau ghi log rồi chạy lại cùng mốc. Các khóa đã có được dùng lại. Delta từ chối lệnh xóa thử trên cả hai bảng của fixture. |
| Đối soát từ đúng dự đoán | Demo giữ nguyên đủ 372 dòng dự đoán và tính lại sai số từ P50 đã ghi. Test tích hợp giữ riêng đơn chưa có nhãn. |
| Lookup cùng mốc công bố | AppTest kiểm đủ bốn mốc sau giao, tra cứu khi còn 0 đơn mở, sai mã và trường hợp replay đã tiến mốc. |
| Hồi quy batch và incremental | Hai integration batch, hai integration Delta cục bộ, một integration replay MinIO/Prefect và một integration điều phối đều đạt. |

Hồi quy Jupyter phát hiện pandas 2.0.3 có thể trả median `pd.NA` khi một
cột đặc trưng thiếu toàn bộ giá trị trong tập fit. Bước đóng gói mô hình
chuyển median về kiểu số trước khi lưu, giữ giá trị thiếu để LightGBM
xử lý như trước. Chạy lại cấu hình khóa trên CSV Yantai cho SHA-256
trùng tuyệt đối ở `eta_model.json`, `predictions.csv` và `summary.json`.

## Giới hạn

Đây là replay lịch sử tại các mốc công bố. Đơn đã đóng giữa hai mốc
trước khi được chấm sẽ không có dự đoán được tạo bù. Lịch sử để dựng
feature và bản xuất tra cứu hiện được xử lý trong bộ nhớ driver. Các
chỉ số đối soát mô tả nhóm dự đoán thực sự được ghi trong demo. LaDe
chưa có hạn giao cam kết theo từng đơn hay giai đoạn đánh giá độc lập.

## Tệp thay đổi

- `pipeline/delivery_operations_flow.py` điều phối replay và công bố.
- `src/lakehouse/dispatch.py` dựng ứng viên và xếp danh sách theo dõi.
- `src/lakehouse/delivery_operations.py` lưu log, đối soát và xuất CSV.
- `src/lakehouse/replay.py` chia sẻ thao tác ghi tệp nguyên tử và khởi
  tạo bảng append-only.
- `src/eta/intervals.py` xử lý median thiếu khi đóng gói artifact.
- `dashboard/operations.py` và `dashboard/app.py` đọc snapshot và tra cứu.
- `scripts/checks/verify_delivery_operations.py` xác minh và lưu bằng chứng
  từ hai mốc trên CSV Yantai.
- `tests/test_delivery_operations.py` kiểm quy tắc điều phối, trạng thái
  dashboard và đường phục hồi qua Prefect/MinIO.
- `docs/delivery_operations.md`, `docs/implementation_status.md`,
  `docs/v3.md`, `docs/incremental_etl.md` và
  `docs/eta/phase1_ml_correctness.md` ghi kết quả và phân biệt các lượt
  nghiệm thu lịch sử với hồi quy hiện tại.
