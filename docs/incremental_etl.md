# Phase 2 · Nghiệm thu incremental replay

Audit bắt đầu từ HEAD `17f66f7` và các thay đổi V3 đang có trong
workspace. Pipeline batch Prefect và Notebook 02 là đối chứng. Hợp đồng
feature, cấu hình và kết quả Phase 1 vẫn thuộc [báo cáo ML Correctness](eta/phase1_ml_correctness.md).

## Kiến trúc

```mermaid
flowchart LR
    A[CSV LaDe-D đã kiểm SHA-256] --> B[Cửa sổ sự kiện theo thời gian]
    B --> C[Delta Bronze Events]
    C --> D[Delta Silver Order State]
    B --> E[Checkpoint cục bộ]
    D --> E
    F[CLI hoặc Prefect flow riêng] --> B
```

Hai bảng Delta có thể nằm trên đĩa cục bộ hoặc MinIO qua S3A. Chế độ
MinIO dùng cấu hình `create_spark` hiện có và tạo một namespace
`<prefix>/replay-<id>` riêng cho mỗi checkpoint. Checkpoint lưu URI và
endpoint để khôi phục đúng kho. `delivery-incremental-replay` là flow
Prefect riêng gọi cùng `run_replay` với CLI. Bảng Bronze, Silver, Gold
của batch vẫn thuộc pipeline batch. Phạm vi Phase 2 kết thúc ở Order
State và xác minh dữ liệu.

## Hợp đồng dữ liệu

| Bảng hoặc tệp | Grain và các trường |
| --- | --- |
| `bronze_events` | Một dòng mỗi `event_id = order_id/event_type` trong namespace. Trường chung là mã đơn, loại `ACCEPTED` hoặc `DELIVERED` và `event_ts`. |
| Payload `ACCEPTED` | Thành phố, shipper, vùng, AOI, tọa độ đích và GPS lúc nhận có giờ ghi không muộn hơn `event_ts`. |
| Payload `DELIVERED` | Mã đơn và giờ giao trong `event_ts`. Các cột thuộc payload nhận để trống. |
| `silver_order_state` | Một dòng mỗi `order_id`. Có thuộc tính lúc nhận, `accept_ts`, `delivery_ts`, `delivery_minutes`, `label_valid` và `status`. |
| `replay_state.json` | SHA-256 của nguồn, năm, timezone, `cursor` đã hoàn tất và `pending_until` của batch còn dở. Với MinIO có thêm URI và endpoint. |
| `replay_timestamp_issues.json` | Audit trên CSV đã khóa. Mỗi dòng sự cố có mã đơn, loại sự kiện, tên cột, giá trị gốc và lý do. Gồm thời điểm thiếu, parse lỗi và GPS nhận có timestamp sau lúc nhận. |

`event_ts` lấy từ `accept_time` hoặc `delivery_time`, thêm năm 2022
theo hợp đồng nguồn và parse trong Spark timezone Asia/Shanghai. Cột
`ds` không tham gia tính timestamp. Name và SHA-256 của CSV cùng mã đơn
duy nhất cho phép truy lại bản ghi có timestamp lỗi. GPS giao hàng và
thời lượng giao đứng ngoài payload nhận.

Replay coi thời điểm trong CSV là thời điểm sự kiện được phát trong mô
phỏng. LaDe thiếu timestamp ingestion thực tế. Lúc chạy Prefect hay
thời điểm commit Delta chỉ là thời điểm xử lý của hệ thống, không được
dùng thay thời điểm sự kiện.

| `status` | Ý nghĩa |
| --- | --- |
| `OPEN` | Đã có nhận, chưa có giao trong Bronze. |
| `DELIVERED` | Đã có cả nhận và giao, giờ giao từ giờ nhận trở đi. |
| `DELIVERY_ONLY` | Đã có giao, chưa có nhận. |
| `INVALID_TIMELINE` | Có cả hai sự kiện, giờ giao sớm hơn giờ nhận. |

`label_valid` đúng khi có cả hai mốc và thời lượng dương. Đơn `DELIVERED`
cùng timestamp nhận và giao vẫn giữ trong State với `label_valid=false`.
Silver batch chỉ giữ thời lượng dương. Chênh lệch grain cần được đối soát
với Rejected batch trước khi giải thích bằng chất lượng dữ liệu.

## MERGE và khôi phục

1. Replay mở cửa sổ `[cursor, end)`, ghi `pending_until=end` vào
   checkpoint trước khi sửa bảng.
2. Bronze bỏ các lần gửi lại có payload giống hệt, phát hiện xung đột
   cho cùng ID trong batch hoặc với bản đã có. MERGE chỉ chèn ID mới.
3. Silver đọc lại tất cả sự kiện Bronze của các khóa có mặt trong batch.
   MERGE theo mã đơn, cập nhật khi nội dung thay đổi. Một sự kiện cũ
   đến sau vẫn được tính cùng các sự kiện đã quan sát của đơn.
4. Sau khi hai MERGE trả về thành công, checkpoint tiến tới `end` và
   bỏ `pending_until`.

Nếu dừng sau Bronze, sau Silver hoặc trước khi ghi trạng thái hoàn tất,
lần kế tiếp dùng lại đúng khoảng đã lưu. Hai merge giữ cùng khóa và giá
trị nên lần thử lại không tạo bản ghi trùng. Gọi lại mốc đã hoàn tất
chạy 0 batch. Đọc trực tiếp Delta giữa hai commit có thể thấy tiến độ
khác nhau; người đọc cần kiểm tra checkpoint trước khi công bố snapshot.

Khi checkpoint đã commit dữ liệu, Replay kiểm tra cả hai đường dẫn có
nhận diện được là bảng Delta trước khi chạy tiếp hoặc trả về 0 batch.
Nếu thiếu bảng, lỗi nêu tên bảng và giữ nguyên `cursor`, `pending_until`.
Batch đầu tiên còn dở vẫn có thể tạo bảng còn thiếu khi `cursor` trùng
sự kiện đầu tiên của CSV. Quy tắc áp dụng cho Delta cục bộ và MinIO/S3A.
Khôi phục bảng từ bản sao đúng checkpoint hoặc phát lại vào kho mới.
Dùng `--verify` để đối soát nội dung với full replay tại cùng cutoff.

Khóa file và thay file nguyên tử chỉ chạy trên thư mục checkpoint cục
bộ. Trong Docker nên đặt dưới thư mục `reports/v3/` được bind mount vào
Jupyter. Giữ một bản checkpoint bền vững và một tiến trình ghi cho mỗi
namespace. Delta S3A ghi dữ liệu và transaction log thông qua Spark.
UID của namespace tách kho với các replay mới. Khi mất checkpoint có thể
phát lại CSV vào namespace mới. Khôi phục namespace cũ cần bản checkpoint
đúng với namespace đó. [Delta Lake về chế độ ghi S3 một driver](https://docs.delta.io/delta-storage/#single-cluster-setup-default)

### Late arrivals

`merge_event_batch` xử lý batch sự kiện được đưa vào ngoài thứ tự khi
mỗi ID vẫn bất biến. Kiểm thử đưa `DELIVERED` vào Delta trước rồi mới
gửi `ACCEPTED` có event time cũ hơn. State tới trước là `DELIVERY_ONLY`,
sau đó trở thành `DELIVERED` với đủ hai mốc. Thử gửi lại sự kiện nhận cũ
phải giữ nguyên lần giao. Payload sửa cho cùng ID bị từ chối.

CLI replay tiến theo event time của một CSV có checksum cố định. API
nhận sự kiện live, ingestion clock, watermark theo độ trễ và sửa payload
đã ghi nằm ngoài cơ chế này. Hai kiểu thứ tự được kiểm riêng để không
suy ra ingestion time từ việc sắp xếp CSV.

## Chạy lại

Chạy trong container Jupyter có Spark và Delta 3.3.2. Dùng một thư mục
checkpoint mới cho từng replay. Đường dẫn đầu vào là file CSV chứa trong
workspace được mount vào Jupyter.

```powershell
docker compose exec jupyter python -m lakehouse.replay --source data/delivery_yt.csv --warehouse reports/v3/phase2-local --until 2022-09-13T10:00:00 --batch-hours 2400 --verify
docker compose exec jupyter python -m pipeline.incremental_flow --source data/delivery_yt.csv --warehouse reports/v3/phase2-minio --minio-prefix s3a://lakehouse/v3-replay --until 2022-09-13T10:00:00 --batch-hours 2400 --verify
```

Lệnh Prefect cần `PREFECT_API_URL` truy cập được và MinIO có bucket đã tạo.
Giữ cùng checkpoint và cấu hình endpoint khi tiếp tục. Lệnh đối soát
đọc mốc cuối trực tiếp từ nguồn, phát đến sau giờ giao cuối cùng, dựng
lại Silver batch trong bộ nhớ rồi so cả hai chiều. Cờ `--demo` chạy thêm
thử lỗi trước khi ghi checkpoint cuối trên đơn thật.

```powershell
docker compose exec jupyter python -m scripts.checks.verify_replay --warehouse reports/v3/phase2-verification --demo
docker compose exec jupyter python -m pytest -m "not integration" -q
docker compose exec jupyter python -m pytest -m integration tests/test_replay_integration.py -q
docker compose exec jupyter python -m pytest -m integration tests/test_incremental_services.py -q
```

Danh sách trường tương đương khi đối chiếu gồm mã đơn, dữ liệu nhận,
hai timestamp sự kiện, thời lượng và cờ dùng làm nhãn. Dữ liệu GPS lúc
nhận phía batch được áp cùng phép che timestamp trước khi so sánh.

## Kết quả kiểm thử khi nghiệm thu Phase 2

- Windows có **63 test đạt** tại mốc này. 8 test Spark được bỏ qua trong
  môi trường đó và 5 test integration nằm ngoài marker đã chọn. Kiểm
  tra cấu hình Docker Compose đạt.
- Delta cục bộ có **2 test đạt**. Các test thực sự ghi và đọc transaction
  Delta, chèn lỗi vào đường khôi phục và kiểm lại dữ liệu đã commit.
- MinIO và Prefect có **1 test integration đạt** trong mạng Docker
  cô lập. Prefect API trả trạng thái `COMPLETED` cho flow run
  `eb179592-12e6-4789-a5dc-ee8edc54132e`. Spark đọc lại Bronze và
  Silver qua S3A. Hai checkpoint dùng cùng prefix nhưng có hai namespace
  riêng. Cùng mã đơn ở kho đầu đã giao, còn ở kho thứ hai vẫn mở. Gọi
  lại mốc đã hoàn tất của kho đầu chạy 0 batch.

Kết quả hồi quy sau khi tích hợp điều phối được cập nhật trong
[trạng thái triển khai](implementation_status.md#kiểm-thử).

## Đối soát toàn bộ Yantai

CSV khớp SHA-256 đã khóa. Đơn nhận cuối lúc 20:19 ngày 31/10/2022. Đơn
giao cuối lúc 22:31 ngày 05/11/2022. Lượt kiểm chứng dùng cutoff loại trừ
**22:31:01 ngày 05/11/2022**, giờ Asia/Shanghai.

| Chỉ số | Đọc từ Delta và phép đối soát |
| --- | ---: |
| ACCEPTED có timestamp hợp lệ | 206.431 |
| DELIVERED có timestamp hợp lệ | 206.431 |
| Sự kiện duy nhất / trùng | 412.862 / 0 |
| Đơn duy nhất / trùng | 206.431 / 0 |
| `OPEN` | 0 |
| `DELIVERED` | 206.431 |
| `DELIVERY_ONLY` | 0 |
| `INVALID_TIMELINE` | 0 |
| `label_valid=true` | 206.062 |
| Giao khác ngày nhận | 2.987 |
| Tổng thời lượng của nhãn hợp lệ | 3.318.169.380 giây, tức 55.302.823 phút |
| Silver batch / Rejected batch | 206.062 / 369 |

So sánh cả hai chiều khớp **206.431 khóa và 15 trường tương đương** với
kết quả từ `split_silver` của notebook batch. Replay lưu 369 đơn có
thời lượng bằng 0 dưới trạng thái `DELIVERED` với `label_valid=false`.
Đây là 369 đơn thuộc Rejected của batch. Kiểm tra nguồn ghi nhận 0 lỗi
timestamp hoặc GPS nhận có timestamp về sau trên CSV này.

## Demo với đơn 1213589

Dòng 159.174 trong CSV nguồn.

```csv
order_id,region_id,city,courier_id,lng,lat,aoi_id,aoi_type,accept_time,accept_gps_time,accept_gps_lng,accept_gps_lat,delivery_time,delivery_gps_time,delivery_gps_lng,delivery_gps_lat,ds
1213589,151,Yantai,2700,121.36001,37.5687,12916,1,09-13 06:37:00,09-13 06:37:00,121.33852,37.54614,09-13 08:18:00,09-13 08:18:00,121.35843,37.56827,0913
```

Hai sự kiện đọc lại từ Bronze.

| event_id | event_ts | Payload |
| --- | --- | --- |
| `1213589/ACCEPTED` | 13/09/2022 06:37:00 | Vùng 151, shipper 2700, AOI 12916, tọa độ đích (37.56870, 121.36001) và GPS nhận (37.54614, 121.33852) ghi lúc 06:37:00. |
| `1213589/DELIVERED` | 13/09/2022 08:18:00 | Mã đơn, loại sự kiện và giờ giao. Các cột payload nhận đều trống. |

| Mốc thực thi ngày 13/09 | Sự kiện Bronze | Đơn Silver | State của 1213589 |
| --- | ---: | ---: | --- |
| Chốt 06:37:00, trước khi nhận | 301.824 | 150.918 | Bronze và Silver chưa có dòng của đơn. |
| Chốt 06:37:01, sau khi nhận | 301.830 (+6) | 150.924 (+6) | `OPEN`, chưa có giờ giao, `label_valid=false`. |
| Dừng giả lập sau hai MERGE của batch tới 08:18:01 | 301.887 (+57) | 150.976 (+52) | `DELIVERED`, giao lúc 08:18:00, 101 phút, `label_valid=true`. |
| Phục hồi batch còn dở | 301.887 (+0) | 150.976 (+0) | Cùng trạng thái sau khi giao. |

Checkpoint trước lỗi có `cursor=06:37:01`, `pending_until=null`. Tại
điểm dừng giả lập, cả hai bảng đã commit nhưng `cursor` vẫn là 06:37:01
và `pending_until=08:18:01`. Khôi phục chạy **1 batch**, tiến `cursor`
tới 08:18:01 và đặt `pending_until=null`. Chạy lại thêm một lần ở mốc
đó trả **0 batch**. Đây là số đọc từ Delta và checkpoint của lượt chạy
trên Yantai, sau khi chèn lỗi ngay trước thao tác ghi checkpoint cuối.

Số liệu, payload đầy đủ và các checkpoint nằm trong
`debug-logs/v3/phase2-verification/replay_verification.json`.

## Nghiệm thu các ca replay

| Ca | Yêu cầu | Trạng thái | Bằng chứng |
| --- | --- | --- | --- |
| 1 | ACCEPTED tạo `OPEN` | PASS | Đọc Silver sau lần nhận trong test Delta cục bộ. |
| 2 | DELIVERED cập nhật đơn đã nhận | PASS | Kiểm `DELIVERED` và thời lượng 60 phút. |
| 3 | Nhận và giao khác ngày | PASS | Bản ghi nhận 23:50 và giao 01:10, thời lượng 80 phút. |
| 4 | Nhận và giao cùng timestamp | PASS | Trạng thái `DELIVERED`, `label_valid=false` với thời lượng 0. |
| 5 | DELIVERED đến trước ACCEPTED | PASS | Chạy hai lần ghi riêng, lần thứ nhất chỉ có giao. |
| 6 | Sự kiện cũ tới muộn | PASS | Gửi ACCEPTED có event time cũ vào batch sau khi giao đã commit, giữ nguyên mốc giao. |
| 7 | Nạp cùng sự kiện nhiều lần | PASS | Đưa nhận trùng trong batch, gửi lại sau đó và kiểm hai khóa Bronze duy nhất. |
| 8 | Payload khác cùng event_id | PASS | Thay vùng của ID đã lưu, bắt lỗi và kiểm Silver giữ nguyên. |
| 9 | Lỗi sau Bronze commit | PASS | Bronze có sự kiện mới, Silver còn `OPEN`, checkpoint còn pending. |
| 10 | Lỗi sau Silver commit | PASS | Silver đã `DELIVERED`, checkpoint vẫn ở mốc cũ. |
| 11 | Lỗi trước khi ghi checkpoint hoàn tất | PASS | Chặn ghi checkpoint cuối, kiểm batch vẫn pending. |
| 12 | Chạy lại batch đang dở | PASS | Đọc lại hai bảng, so với phép dựng tại cùng mốc, xác nhận không trùng. |
| 13 | Chạy lại mốc đã hoàn tất | PASS | Lượt sau trả về 0 batch trong cả test cục bộ và MinIO. |
| 14 | Chặn sự kiện tại hoặc sau mốc replay | PASS | Dùng cutoff đúng giờ nhận của một đơn và kiểm không có sự kiện tại hoặc sau cutoff. |
| 15 | Đối soát toàn bộ dữ liệu với batch | PASS | Phát qua lần giao cuối và so từng dòng trên 15 trường của 206.431 đơn. |
| — | Event time, payload, khóa và dấu vết lỗi | PASS | Test epoch theo Asia/Shanghai với `ds` khác ngày nhận, kiểm GPS chưa khả dụng và truy dấu timestamp lỗi qua mã đơn và checksum. |
| — | MinIO, Prefect, cách ly namespace và checkpoint | PASS | Flow hoàn tất trên Prefect API và đọc lại Delta qua S3A từ Spark session khác. |
| — | Bảo toàn Phase 1, notebook, báo cáo và pipeline batch | PASS | SHA các tệp được bảo vệ khớp đầu lượt. Đối soát batch dùng notebook ở chế độ đọc. |
| — | Nhận dữ liệu live và lưu ingestion time | NOT IMPLEMENTED | CLI phát CSV theo event time. Test late arrival kiểm ở tầng MERGE. |
| — | Nhiều writer trên cùng namespace MinIO | NOT IMPLEMENTED | Một thư mục checkpoint bền vững và một writer cho mỗi namespace. |

## Tệp thay đổi

- `src/lakehouse/replay.py` bổ sung báo cáo timestamp lỗi và đích S3A.
- `pipeline/incremental_flow.py` chạy replay trong flow Prefect riêng.
- `scripts/checks/verify_replay.py` chạy đối soát toàn nguồn và demo
  khôi phục từ dữ liệu thật.
- `tests/test_replay_integration.py` mở rộng các điểm chèn lỗi, kiểm
  thứ tự đến, khử trùng và payload xung đột.
- `tests/test_incremental_services.py` kiểm MinIO, Prefect và cách ly
  namespace.
- `docs/incremental_etl.md` và `docs/v3.md` ghi kiến trúc, lệnh và kết quả.
