# Lakehouse-LaDe V3 · Nghiệm thu cuối

Ngày kiểm tra **03/12/2026**. Nhánh `feature/eta-interval-demo` có HEAD
`17f66f77cf35c4cf3c32a100288fc4ee27d987eb`. Phạm vi nghiệm thu gồm
source V3 hiện tại trong workspace, kể cả diff và tệp V3 chưa được
track. Bản sao sạch được tạo từ nội dung tệp trên đĩa. Danh mục SHA-256
ở `debug-logs/v3/final-acceptance/final_source_manifest.json` xác định
bản được kiểm tra. Digest của 125 tệp ngoài Markdown là
`f07a9e2e8b2fad216ed6700d8fad116a6f4bc1dcb4ad42a63052dc3a783ead86`.

## Kiến trúc và hợp đồng đã rà soát

| Nhánh hoặc tầng | Đầu vào | Đầu ra và grain |
| --- | --- | --- |
| Bronze batch | `data/delivery_yt.csv`, 17 cột nguồn | Delta giữ một dòng chuỗi cho mỗi `order_id` |
| Silver và Rejected | Bronze | Hợp hai bảng giữ đủ khóa Bronze, tách theo hợp đồng thời gian và thời lượng. Rejected có lý do. |
| Star Schema | Silver | Fact một dòng mỗi đơn. Năm dimension theo khóa shipper–phiên bản, vùng, AOI, ngày và giờ. |
| ML batch | Bronze cho Protocol B/P, lịch sử Bronze và Fact cho Spark LR/GBT | Dự đoán và metric theo giao thức, tập chấm và kiểu truy vấn tương ứng |
| MySQL và phân tích Streamlit | Fact, dimension, metric và trạng thái lượt Prefect | Bảng serving cùng `pipeline_run_id`. Trang chỉ đọc khi lượt mới nhất hoàn tất và bảng bắt buộc đồng nhất mã. |
| ML Correctness V3 | Sự kiện nhận/giao từ CSV đã khóa | Tập ứng viên và nhãn riêng theo `order_id`, artifact có 21 feature theo đúng thứ tự cấu hình |
| Incremental Bronze / Silver | Sự kiện tại giờ Yantai thuộc `[cursor, end)` | `bronze_events` một dòng mỗi `event_id`, `silver_order_state` một dòng mỗi đơn |
| Điều phối V3 | Silver quan sát được, checkpoint và mô hình Phase 1 | Prediction Log và Evaluation Delta trên MinIO, mỗi bảng tối đa một dòng mỗi đơn trong namespace |
| Tra cứu | Tệp snapshot, CSV vòng đời và checkpoint cùng namespace và mốc | Timeline theo mã đơn, ETA gốc và số liệu đối soát sau giao |

Spark parse timestamp theo `Asia/Shanghai` với năm 2022 cho CSV đã
khóa. Replay đánh dấu `pending_until` trước khi ghi. Bronze MERGE
chèn sự kiện mới và từ chối payload xung đột. Silver MERGE trạng thái
của khóa bị tác động từ các sự kiện đã ghi. Checkpoint giữ namespace
riêng và chỉ tiến khi cả hai commit xong.

| Timestamp trong V3 | Ý nghĩa |
| --- | --- |
| `query_ts` | Giờ nhận đơn. Đặc trưng của đơn và lịch sử khả dụng được tính theo mốc này. |
| `issued_at` | Mốc điều phối đã phát hành dự đoán trên đồng hồ replay. Thời điểm giao từ mốc này trở đi chưa được quan sát. |
| `delivery_ts` | Giờ giao trong nguồn. Sự kiện chỉ vào trạng thái khi replay đi qua timestamp của nó. |
| `evaluated_at` | Mốc công bố Evaluation lần đầu, sau khi thấy sự kiện giao và nhãn hợp lệ. |

V3 giữ ứng viên độc lập với nhãn. Fit, tuning và conformal chỉ ghép
nhãn đã đến trước cutoff của từng tập. Mốc `available_from` ràng buộc
giờ nhận được chấm bằng mô hình đã nạp. Protocol P gốc và các report
benchmark giữ nguyên thiết kế và cohort đã công bố. [Phase 1](eta/phase1_ml_correctness.md)

## Cài đặt và môi trường kiểm tra

| Yêu cầu | Trạng thái | Bằng chứng |
| --- | --- | --- |
| Cài Python ở bản sao sạch | PASS | Windows Python 3.12.16, `uv pip install -e .` và kiểm dependency trên môi trường mới. |
| Build từ source, Spark và Delta | PASS | Build mới Jupyter/Prefect và Streamlit bằng Dockerfile của repo. Jupyter Python 3.11.10, Spark 3.5.3, Delta 3.3.2. S3A dùng Hadoop AWS 3.3.4. |
| Chế độ nhẹ Compose | PASS | Kiểm Compose gốc. Dùng project riêng với tên, cổng và volume kiểm thử cô lập. Spark tải JAR qua Maven theo cấu hình Compose, gồm JDBC 8.0.33. |
| Bucket MinIO và MySQL mới | PASS | `minio-init` tạo bucket `lakehouse` và thoát 0. MySQL 8.4.13 khởi tạo database `delivery_source`. |
| Prefect, Jupyter, Streamlit | PASS | Prefect 3.9.6 trả HTTP 200. JupyterLab 4.2.5 có trang đăng nhập. Streamlit 1.68.0 phục vụ giao diện được kiểm bằng Edge. |

Scope kiểm cài đặt là chế độ nhẹ. Hive/Thrift và Metabase là tùy chọn,
tham khảo các gói tải và lệnh trong README. Tệp mô hình dùng trong demo
được tạo ngay từ bản sao sạch. Các artifact của workspace gốc chỉ
dùng để đối chiếu SHA-256.

Jupyter dùng pandas 2.0.3, NumPy 1.26.4, PyArrow 17.0.0 và
LightGBM 4.7.0. Dashboard mới build dùng pandas 3.1.2, Plotly 7.2.0
và SQLAlchemy 2.1.9. Docker có khoảng 6,74 GiB RAM trong lượt này.

## Hồi quy và các điều kiện phase

| Bộ kiểm tra | Trạng thái | Kết quả lượt này |
| --- | --- | --- |
| Python unit trên Windows sạch | PASS | 64 đạt. 8 Spark bỏ qua vì thiếu PySpark, 6 integration ngoài marker. |
| Python và Spark trong Jupyter mới build | PASS | 72 đạt, gồm đủ 8 ca Spark. 6 integration ngoài marker. |
| Integration batch | PASS | 2 ca dùng fixture. Prefect, MinIO và MySQL thật kiểm lỗi ghi serving, hồi phục lần chạy và mất khóa MySQL. |
| Integration incremental | PASS | 2 ca Delta cục bộ và 1 ca Prefect/MinIO, kiểm late arrival, khôi phục và namespace. |
| Integration Delivery Operations | PASS | 1 ca Prefect/MinIO kiểm lỗi sau Prediction Log, lỗi sau Evaluation, retry tại cùng mốc, chưa có nhãn và Delta từ chối xóa. |
| Schema, Compose và mã notebook | PASS | Schema pass, Compose pass, 54 cell code trên 8 notebook parse được. Kiểm XML/JAR và CSV đạt. |
| Streamlit AppTest và Edge | PASS | AppTest đọc 206.062 đơn và metric của lượt MySQL hiện tại. Điều phối khớp 20 mã ưu tiên, có hai mốc tra cứu trước giao và bốn mốc sau giao. Đã kiểm không có đơn mở, sai mã, replay dở và snapshot cũ. Edge chạy giao diện thật và ghi ảnh chính. |
| Phase 1, leakage và mô hình đã khóa | PASS | Kiểm bất biến với dữ liệu tương lai, tập nhãn độc lập, cutoff, mốc khả dụng và dự đoán một đơn khớp batch. Ba artifact khớp SHA-256. |
| Phase 2, đối soát dữ liệu thật | PASS | 412.862 sự kiện, 206.431 khóa đơn và 15 trường tương đương với batch đọc lại từ Delta. |
| Phase 3, demo hai mốc thật | PASS | 372 dòng dự đoán giữ nguyên qua hai mốc và có 372 dòng Evaluation. Cả sáu giá trị ETA khớp CSV Phase 1 trên cùng mã đơn và giờ nhận. Chạy lại mốc cuối giữ nguyên phiên bản Delta. |

Windows và Jupyter kiểm cùng bộ non-integration. Tổng số kết quả
không cộng hai môi trường. Toàn bộ 6 integration chạy trong một lượt
trên Docker. Số test giữ nguyên so với Phase 3 vì ca lỗi sau
Evaluation mở rộng một test có sẵn. JUnit XML được lưu trong
`windows-unit.xml` và `clean-source/reports/v3/final-tests/` dưới
`debug-logs/v3/final-acceptance/`. Phần lịch sử của từng phase nằm
trong [trạng thái triển khai](implementation_status.md#kiểm-thử).

## Tái lập Phase 1

Chạy lại trên Python 3.12.16 với pandas 2.3.3, NumPy 2.5.5,
scikit-learn 1.9.1, LightGBM 4.7.0 và SciPy 1.18.1. SHA-256 của
`config/eta-phase1-v3.yaml` là
`0f426a10753bdb7b9363911be968651fd7c6c9373ab39fa966edf7e0a7886cd7`.

| Artifact | SHA-256 trùng bản đã khóa |
| --- | --- |
| `eta_model.json` | `19f593445011b4a4f686e4f3ca7eb5ef8d90e5f04a0f9d8cebe595b6253e07ea` |
| `predictions.csv` | `a8a99ab0df341d394ec593fe8ce74c95e889c66541477f0fb9b77aeab23ce67d` |
| `summary.json` | `a68adb0e383b04b8f503d500fa283d7c1dfd07ed943711ea1b71c3b3a1dc221d` |

Đọc lại mô hình xác nhận **21 feature**. Cửa sổ phát triển Yantai có
**12.519 ứng viên, 12.519 dự đoán và 12.504 nhãn hợp lệ**. MAE P50
**94,85 phút**, độ phủ thực nghiệm khoảng 80% **83,08%**. Cửa sổ này
đã được sử dụng trong quá trình phát triển.

## Batch toàn bộ Yantai

Lượt Prefect `bd0534df-c365-4638-afd8-7a4f764696f4` hoàn tất cả tám
task trên CSV Yantai. SHA-256 nguồn là
`aa5bca7fdaa8c89d4ab50a2ed2b94fb09f608acc49fc1108a1a612e9c0f5a7ad`.
Dữ liệu được đọc từ CSV trong bản sao sạch và được xác minh sau ghi.

| Bảng Delta đọc lại | Số dòng | Số khóa đơn duy nhất |
| --- | ---: | ---: |
| Bronze | 206.431 | 206.431 |
| Silver | 206.062 | 206.062 |
| Rejected | 369 | 369 |
| Fact | 206.062 | 206.062 |

Năm dimension có 226 phiên bản shipper, 17 vùng, 8.152 AOI, 189 ngày
và 24 giờ. Đọc lại Fact không thấy khóa dimension rỗng hoặc khóa
ngoại thiếu tham chiếu ở cả sáu trường. Dashboard kiểm đủ 12
bảng MySQL bắt buộc cùng mã `ebd1fee48be74dd5a3ab18366e350fb5` và
tổng 206.062 đơn. Khi batch còn `RUNNING`, giao diện thực tế ẩn KPI.
Khi hoàn tất, mục ETA của lượt này hiển thị 7.610 đơn trong cửa sổ
phát triển cuối, MAE điểm trung bình ba seed 107,62 phút.

Lượt full chạy cấu hình batch tiêu chuẩn, gồm Protocol B, Protocol P
và Spark LR/GBT. Nhánh tùy chọn `--eta-intervals` được kiểm bằng bộ
fixture batch. `final-batch/batch_verification.json` và
`final-batch/flow_result.json` nằm trong `reports/v3/` của bản sao
sạch. Đây là lần chạy toàn nguồn, tách khỏi hai integration dùng fixture.

## Đối soát incremental

Đọc lại trên cùng CSV, từ MinIO của chính lượt nghiệm thu. Bronze có
**412.862 sự kiện duy nhất** và Silver có **206.431 khóa đơn duy nhất**.
Có 206.062 nhãn hợp lệ, 369 nhãn không hợp lệ và 2.987 đơn giao khác
ngày nhận. So sánh theo multiset cả hai chiều khớp **15 trường** trên
206.431 đơn khi ghép Silver và Rejected của batch rồi áp cùng quy
tắc GPS nhận. Fact khớp toàn bộ 206.062 khóa của Silver batch.

Ca đến muộn được kiểm ở tầng MERGE khi sự kiện có event time cũ được
gửi sau, cùng ca lỗi ghi checkpoint và gửi lại sự kiện. Điều kiện
duy nhất và quy tắc phục hồi được trình bày trong
[nghiệm thu incremental](incremental_etl.md). Bằng chứng đối soát mới
là `final-operations/final_readback.json` trong `reports/v3/` của bản
sao sạch.

## Nghiệm thu điều phối

| Tại mốc replay, giờ Yantai | Đơn mở | Dự đoán gốc | Đề xuất theo dõi | Đã đối soát |
| --- | ---: | ---: | ---: | ---: |
| 13/09/2022 10:00:00 | 383 | 372 | 20 | 0 |
| 05/11/2022 22:31:01 | 0 | 372 | 0 | 372 |

Hai lần chạy trên namespace MinIO mới ghi các ID Prefect đầu và cuối
`29115c33-4ced-43c6-9093-d7f7e534e41c` và
`bb2e51c5-28e5-418e-8a3e-38c25729afc6`. Các chỉ số của 372 đơn
đã ghi dự đoán gồm MAE P50 140,09 phút, độ phủ 76,08% và tỷ lệ trong
hạn P90 hiệu chỉnh 91,13%. Streamlit tra được đơn `2707255` dù không
còn đơn mở. Ảnh trong `debug-logs/v3/final-acceptance/screenshots/`
được chụp trực tiếp từ ứng dụng chạy trên máy kiểm tra.

| Ảnh | Trạng thái quan sát |
| --- | --- |
| `batch-running.png` | Batch đang xử lý, KPI bị ẩn |
| `analytics-yantai.png`, `ml-metrics-yantai.png` | Lượt batch Yantai đã hoàn tất và phần metric ETA của lượt đó |
| `operations-before.png`, `operations-lifecycle-detail.png` | Điều phối ở mốc đầu và tra bốn timestamp của đơn `2707255` ở mốc cuối |
| `operations-closed-between.png` | Tra đơn `163529` đã giao giữa hai mốc, không có ETA được phát hành |

Prediction Log phát hành theo ca mô phỏng cho các đơn còn mở đủ điều
kiện. Đơn `163529` nhận lúc 10:01 và giao lúc 11:09 ngày 13/09/2022,
nằm trọn giữa hai mốc công bố. Đọc lại thấy `DELIVERED` trong Silver
cùng mã đơn, và không có dòng trong Prediction Log hoặc Evaluation.
Tra cứu trên Edge xác nhận đơn chỉ hiện khi xem mốc cuối.

Chạy lại mốc cuối qua lượt Prefect
`2c1cfd68-c6ae-4a0d-8134-650bf88e447d` thực hiện **0 batch**. Cả hai
bảng append-only giữ phiên bản 1. Checksum CSV vòng đời vẫn là
`47dda0c2ac3396c590b7d08b6178dcec4f5a0f307aa606ec7917ad70296641d6`.
Tệp `demo_verification.json`, `prediction_log.csv`,
`delivery_evaluation.csv` và `final_readback.json` nằm trong
`reports/v3/final-operations/` của bản sao sạch.

## Giới hạn nghiên cứu và vận hành

- Cửa sổ phát triển V3, nhóm 372 đơn đang mở và cohort của Protocol P/B
  lịch sử có mục đích và mẫu số riêng. Kết quả chưa chứng minh ETA đạt
  yêu cầu của một SLA theo từng đơn hoặc hiệu quả can thiệp tại đơn vị
  vận hành.
- Replay xem event time trong CSV là lúc phát sự kiện. Hệ thống chưa có
  timestamp ingestion thực, nhiều writer cho cùng namespace hay xử lý
  mọi lần nhận trực tuyến.
- Hồi quy khôi phục chèn lỗi ở ranh giới giữa các thao tác ghi. Cơ chế
  Delta xử lý transaction của từng bảng. Đọc trực tiếp kho trong lúc
  flow ghi có thể thấy trạng thái trung gian. Dashboard kiểm checkpoint
  hoặc run ID trước khi hiển thị.
- Các bước ETA đọc dữ liệu vào bộ nhớ driver. Lượt batch đầy đủ mất
  khoảng 15 phút trong môi trường kiểm tra, gồm tải JAR lần đầu. Kịch
  bản bảo vệ dùng kết quả chuẩn bị trước.

## Phạm vi, thay đổi và vệ sinh release

- README được cập nhật ở các mục kiến trúc V3, tạo artifact, chạy replay,
  dashboard, lỗi thường gặp và phạm vi. Nội dung audit, sơ đồ batch,
  benchmark lịch sử và hướng dẫn thao tác hiện có được giữ.
- `tests/test_delivery_operations.py` mở rộng ca phục hồi có sẵn để
  kiểm chèn lỗi sau Evaluation và trước khi công bố snapshot. Cơ chế
  Prediction Log và Evaluation tiếp tục dùng đường hiện có.
- `docs/demo_guide.md` là kịch bản bảo vệ. Tài liệu này và
  `docs/implementation_status.md`, `docs/v3.md` ghi lượt nghiệm thu
  mới tách khỏi các kết quả Phase 1–3 trước đó.

Chỗ thiếu trong bản hướng dẫn cũ là mốc source còn trỏ tới `main` và
phần hướng dẫn vận hành chưa có lệnh V3. README dùng phạm vi V3 và giữ
`.env` hiện có khi khởi tạo. Ca lỗi sau Evaluation bổ sung bằng chứng
phục hồi ở ranh giới công bố. Lượt này không thay đổi thuật toán hoặc
logic ghi dữ liệu của các phase.

| Kiểm tra release | Trạng thái | Kết quả |
| --- | --- | --- |
| Cấu hình ML, CSV, Protocol P và report lịch sử | PASS | SHA cấu hình và CSV khớp. Git diff không có thay đổi ở notebook, hai module Protocol P/PIT và `reports/eta/`. |
| Secret, đường dẫn và liên kết | PASS | Soát danh sách tệp, mẫu token/khóa riêng, đường dẫn máy cá nhân và link nội bộ ở tám tài liệu. Template `.env.example` chỉ chứa giá trị local mặc định. `.env`, venv, log, cache và artifact runtime được ignore. |
| Tài liệu và demo | PASS | README theo source V3, script và kịch bản demo 5 phút có thể chạy lại. Có ảnh chụp thật và đầu ra JSON/CSV. |
| Đóng băng chức năng | PASS | Thay đổi Final Acceptance tập trung vào hướng dẫn và phủ lỗi hồi quy. Pipeline, notebook và cấu hình ML đã khóa giữ nguyên qua lượt này. |
| Live ingestion, mọi ACCEPTED được chấm, multi-writer và incremental SCD2 | NOT IMPLEMENTED | Scope V3 là replay CSV với một writer cho mỗi checkpoint. |
| Bằng chứng đánh giá độc lập và hạn giao cam kết thật | NOT IMPLEMENTED | Không có giai đoạn chưa sử dụng hoặc hạn giao riêng từng đơn trong dữ liệu nghiệm thu. |

Các nhóm tệp đề xuất đưa vào commit sau review.

| Nhóm | Tệp |
| --- | --- |
| Cấu hình, build và runtime | `.gitignore`, `pytest.ini`, `config/schema.yaml`, `config/eta-phase1-v3.yaml`, `docker-compose.yml`, `docker/dashboard.Dockerfile` |
| Module và luồng V3 | `src/eta/{dataset,features,intervals,model}.py`, `src/lakehouse/{dispatch,delivery_operations,replay}.py`, `pipeline/{incremental_flow,delivery_operations_flow}.py`, `dashboard/{app,operations}.py` |
| Công cụ tái lập | `scripts/checks/{verify_replay,verify_delivery_operations}.py`, `scripts/experiments/{run_eta_experiment,run_eta_v3}.py` |
| Test | `tests/{test_eta_contract,test_eta_accept_benchmark,test_eta_v3,test_replay_integration,test_incremental_services,test_delivery_operations}.py` |
| Báo cáo và hướng dẫn | `README.md`, `docs/{v3,implementation_status,incremental_etl,delivery_operations,demo_guide,v3_acceptance}.md`, `docs/eta/{leak_inventory,phase1_ml_correctness}.md` |

Các CSV nghiên cứu đang theo dõi, CSV nguồn và JAR Delta phục vụ tái
lập tiếp tục giữ trong repo. Giữ ngoài commit các volume container,
`.env`, `.venv/`, `debug-logs/` và `reports/v3/`, gồm model,
cache/build, ảnh chụp runtime, bản sao workspace và dữ liệu sinh lại.
Có thể trích các JSON tóm tắt và ảnh cần thiết vào hồ sơ bảo vệ.

## Lệnh chạy lại

Chạy tại thư mục source chứa V3. Chuẩn bị Docker Compose chế độ nhẹ,
đợi MinIO, MySQL, Prefect, Jupyter và init bucket sẵn sàng.
[Cài đặt](../README.md#6-cài-đặt) · [Demo 5 phút](demo_guide.md)

```powershell
docker compose config --quiet
docker compose exec -T jupyter python -m scripts.checks.validate_schema
docker compose exec -T jupyter python -m scripts.checks.check_project
docker compose exec -T jupyter python -m pytest -p no:cacheprovider -m "not integration" -q
docker compose exec -T jupyter python -m pytest -p no:cacheprovider -m integration -q
docker compose exec -T jupyter python -u -m pipeline.flow
docker compose exec -T jupyter python -m scripts.experiments.run_eta_v3 --output reports/v3/final-models
docker compose exec -T jupyter python -m scripts.checks.verify_delivery_operations --models reports/v3/final-models --output reports/v3/final-operations --minio-prefix s3a://lakehouse/v3-final-acceptance
```

Để kiểm chính xác ba SHA mô hình qua lượt chạy mới, dùng Windows
cùng môi trường phiên bản ghi ở mục tái lập. Dùng output mới và giữ
mốc, múi giờ cùng checksum nguồn. Luồng batch ghi đè từng bảng trong
kho đã cấu hình, nên dựng kho thử riêng để đối soát bản mới.

## Kết luận

**READY FOR DEMO WITH DOCUMENTED LIMITATIONS.**

Cài đặt chế độ nhẹ, batch Yantai toàn nguồn, replay trên MinIO và
Prefect, tái lập mô hình và các màn hình Streamlit đã được xác minh.
Bộ hồi quy cuối có 72 bài non-integration trong Jupyter và 6 integration
đạt. Kết luận áp dụng cho demo nghiên cứu trên replay lịch sử và các
giới hạn đã ghi ở trên. Source V3 ở workspace local để review trước khi
commit.
