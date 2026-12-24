# Lakehouse Yên Đài và thực nghiệm ETA lúc nhận

## Hình 3.4 · Nguồn và đích dữ liệu

```mermaid
flowchart TD
  C[delivery_yt.csv] --> B[Bronze]
  B --> S[Silver]
  B --> R[Rejected]
  S --> D[Năm chiều gồm Courier SCD2]
  S --> F[Fact]
  D --> F
  B --> P[Protocol B]
  B --> ML[Spark ML]
  F --> ML
  F --> A[Serving]
  P --> M[(MySQL)]
  ML --> M
  A --> M
  M --> U[Streamlit]
  C --> X[pandas · lượt nhận và lịch sử]
  X --> L[LightGBM ngoại tuyến]
  L --> O[Dự đoán và chỉ số trên tệp]
  C --> E[Replay · sự kiện nhận và giao]
  E --> H[Kho Delta và checkpoint riêng]
```

| Quan hệ | Căn cứ từ thư mục gốc |
|---|---|
| CSV, Bronze, Silver, Rejected, chiều và Fact | `pipeline/flow.py`, `src/lakehouse/` và [sáu khóa](star_schema.md) |
| Bronze sang Protocol B và MySQL | `src/eta/batch_eta.py`, `src/eta/dataset.py` |
| Fact, lịch sử Bronze, chỉ số Spark và Serving | `pipeline/flow.py`, `src/lakehouse/serving.py` |
| MySQL sang Streamlit | `dashboard/`, `pipeline/run_state.py`. Chỉ đối chiếu lượt mới nhất COMPLETED khi các bảng cần dùng mang cùng mã công bố |
| CSV sang dự đoán ngoại tuyến | `scripts/experiments/run_eta_v3.py`, `src/eta/dataset.py`, `src/eta/intervals.py` |
| CSV sang trạng thái độc lập | `pipeline/incremental_flow.py`, [quy tắc giữ cặp nguồn, kho và checkpoint](incremental_etl.md) |

## Hình 3.6 · Thứ tự thực thi

```mermaid
flowchart LR
 A[1 Bronze] --> B[2 Silver và Rejected] --> C[3 Courier SCD2] --> D[4 Bốn chiều] --> E[5 Protocol B] --> F[6 Fact và Spark ML] --> G[7 Serving]
```

Theo [flow](../pipeline/flow.py), thứ tự 4 → 5 → 6 không hàm ý Protocol B đọc chiều hoặc Fact đọc kết quả B. Các bước 5 và 6 đã có thể ghi chỉ số khi bước 7 thất bại.

## Bảng 4.8–4.11 theo bản Kien_truc

Từ thư mục gốc trong môi trường Python của dự án, chọn một thư mục đầu ra mới. Ví dụ PowerShell

```powershell
$env:PYTHONPATH = 'src;.'
python -m scripts.experiments.ablation --output runs/ablation42
```

Bảng 4.8 dùng `scripts/checks/doi_chieu_lr.py` và P50 đã hậu xử lý. Bảng 4.9 dùng mã từ `scripts/ablation.py` trong ZIP, bổ sung kiểm tra khóa, nhãn, số cây và đầu ra riêng. Chương trình học ba phân vị cho từng bộ biến, dùng chung dữ liệu theo `config/eta-phase1-v3.yaml`. Seed 42. Trong `results.json`, đọc `features` theo tên trong Bảng C.2, `fit_mae`, `dev_mae` theo phút, `acc30` theo phần trăm và `daily` theo ngày nhận. Bảng 4.10 dùng Replay. Bảng 4.11 tổng hợp bốn tiêu chí.

| Biến | MAE học | MAE phát triển | ACC@30 |
|---|---:|---:|---:|
| 4 | 96,80 | 111,33 | 27,10% |
| 6 | 87,32 | 107,51 | 26,46% |
| 21 | 75,41 | 94,85 | 32,56% |

Mã đơn tách theo thời điểm nhận. Nhãn học, dừng và hiệu chỉnh phải có trước mốc kế tiếp. Cỡ tập 133.147 / 8.802 / 8.656. Trong 12.519 ứng viên từ 13 đến hết 24/09 có 12.504 nhãn dương, gồm 19 lượt giao từ 25/09. MAE lấy trung bình trị tuyệt đối của sai số. ACC@30 đếm cả biên 30 phút. Sai số nhỏ hơn trên cửa sổ đã xem không chứng minh hiệu quả độc lập. Với 21 biến, P10 và P50 dùng hết 2.000 cây, P90 dùng 360. Không thể loại trừ quá khớp hoặc suy ra tác dụng riêng của một biến thêm cùng nhóm.

## Hàng chờ và kiểm tra thời gian

Với nhân viên c, lượt nhận aᵢ và lượt giao dᵢ, ngay trước t, P50 dùng Q_c(t) = ∑ᵢ 1[aᵢ < t] − ∑ᵢ 1[aᵢ ≤ dᵢ < t]. Protocol B dùng aᵢ < dᵢ trong tổng thứ hai. Mọi chênh lệch trên 5.613 trong 7.610 mã chung bằng số đơn trùng hai mốc trước t. Đơn 2627821 lúc 08:54 ngày 20/09 có 37 − 35 = 2. B chọn tối đa 12 đơn dương mỗi người mỗi ngày, không xếp hạng với Bảng 4.8.

Để kiểm lại, sau khi xem mã trong gói kiểm định, giải nén vào thư mục riêng và chạy từ gốc dự án với PYTHONPATH ở trên. Chạy `python <thư-mục>/scripts/compare_eta.py` và `python <thư-mục>/scripts/temporal.py reports/tlcn-runs/p50`. So JSON stdout với queues.json và temporal.json. Phép che bỏ lượt nhận sau mốc, che giao từ mốc và GPS nhận sau mốc. Bốn mốc, 17 lượt, 357 giá trị, không chênh quá 10⁻⁸. Phép thử không xác nhận độ trễ tiếp nhận hoặc tính sẵn có thực tế của tọa độ đích, vùng và loại AOI.

Hồ sơ cục bộ ở `reports/tlcn/chinh-ly-20261218/`. Tách các lần chạy mới khỏi `reports/tlcn-runs/` và bộ khóa cũ.
