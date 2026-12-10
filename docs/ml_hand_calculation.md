# Tính một dự đoán từ dữ liệu thật của Lakehouse-LaDe

Làm phần **Đề bài** trước, sau đó mở **Lời giải** và chạy đúng ô trong
notebook. Số trong bảng rút gọn để đọc. Notebook giữ số gốc để đối chiếu
bằng `assert`. Mọi giờ dưới đây theo Yantai, `Asia/Shanghai`.

## Artifacts

| Nguồn | Phiên bản và phạm vi |
| --- | --- |
| CSV | `data/delivery_yt.csv`, SHA-256 `aa5bca7fdaa8c89d4ab50a2ed2b94fb09f608acc49fc1108a1a612e9c0f5a7ad` |
| V3 locked | `eta-phase1-v3`, seed 42, chấm lượt nhận từ 13/09 đến trước 25/09/2022, 12.519 dự đoán và 12.504 nhãn |
| `eta_model.json` | `19f593445011b4a4f686e4f3ca7eb5ef8d90e5f04a0f9d8cebe595b6253e07ea` |
| `predictions.csv` | `a8a99ab0df341d394ec593fe8ce74c95e889c66541477f0fb9b77aeab23ce67d` |
| `summary.json` | `a68adb0e383b04b8f503d500fa283d7c1dfd07ed943711ea1b71c3b3a1dc221d` |
| Spark baseline | Lượt minh họa `a4236cdb87a5473d95a075cfb5580d6d`, 169.412 đơn fit với nhãn kịp thời, 36.625 đơn chấm từ 01/10/2022, GBT 40 cây, độ sâu 5, step 0,10, seed 42 |
| LightGBM batch | `protocol_b_queue_history`, cửa sổ phát triển cuối 13–24/09/2022, tối đa 12 truy vấn mỗi shipper/ngày, 7.610 nhãn mỗi seed |
| Operations | Prediction Log và Delivery Evaluation ở `reports/v3/defense-evidence/operations`, 372 đơn ghi tại 10:00 ngày 13/09 |

### Chạy từ clone mới

Chuẩn bị sáu tệp V3 trong `lakehouse-v3-locked-inputs.zip` của hồ sơ bàn
giao. Các đường dẫn sau tính từ gốc repo. ZIP chứa thêm
`reports/v3/locked-inputs-sha256.json` để kiểm tra từng tệp sau giải nén.

| Đường dẫn ngoài Git | Cách có tệp |
| --- | --- |
| `reports/v3/refactor/frozen-model/{eta_model.json,predictions.csv,summary.json}` | Sao đúng ba tệp Phase 1 đã khóa |
| `reports/v3/defense-evidence/acceptance/ml_verification.json` | Sao biên bản SHA-256 của Final Acceptance |
| `reports/v3/defense-evidence/operations/{prediction_log.csv,delivery_evaluation.csv}` | Sao hai bảng đối soát của demo nghiệm thu |
| `reports/v3/refactor/spark-fit/{example.json,lr/,gbt/}` và `reports/v3/refactor/spark-fit-checksums.json` | Lệnh `capture_spark_fit` dưới đây tạo trong chính lượt batch của clone |

Từ gốc clone, giải nén gói V3 rồi xác minh checksum trước khi nạp model.

```powershell
Expand-Archive -LiteralPath 'D:/path/lakehouse-v3-locked-inputs.zip' -DestinationPath .
$checksums = Get-Content -Raw reports/v3/locked-inputs-sha256.json | ConvertFrom-Json
foreach ($entry in $checksums.PSObject.Properties) {
    $path = Join-Path 'reports/v3' $entry.Name
    if ((Get-FileHash -Algorithm SHA256 -LiteralPath $path).Hash -ne $entry.Value) {
        throw "SHA-256 không khớp $path"
    }
}
```

Khởi động một dự án Compose mới với volume MinIO và MySQL riêng. Dùng
tên dự án khác nếu tên dưới đã được dùng. Chọn cổng rảnh hoặc dừng dự án
đang giữ cùng cổng. Lệnh capture chạy đủ batch và lưu hai model Spark
cùng vector của một đơn test, với run ID trùng bảng MySQL vừa công bố.

```powershell
docker compose -p lade-notebook-review up -d --build jupyter
docker compose -p lade-notebook-review exec -T jupyter python -m scripts.checks.capture_spark_fit
docker compose -p lade-notebook-review exec jupyter jupyter server list
```

Mở Jupyter và chọn **Run All** theo thứ tự [Notebook 04](../notebooks/04_fact.ipynb)
(bài 9–10), [Notebook 06](../notebooks/06_eta_accept.ipynb)
(bài 1–8, 11–16, 18) và [Notebook 07](../notebooks/07_eta_paper.ipynb)
(bài 17). Notebook 04 kiểm checksum toàn bộ fit rồi đối chiếu run ID
với MySQL. Notebook 06 kiểm nguồn, cấu hình và ba artifact V3 theo biên
bản nghiệm thu. Notebook 07 đọc Bronze và metric Protocol P của batch.
Giữ nguyên lượt MySQL trong khi chạy ba notebook.

Lượt Spark mới có run ID và checksum riêng. Để giữ nhiều lượt, đặt
`--output reports/v3/refactor-review-2/spark-fit` trong một thư mục cha
mới, rồi đặt `LADE_SPARK_FIT_DIR` trong kernel trỏ tới thư mục fit đó.
`LADE_V3_MODELS` có thể trỏ tới bản sao khác của ba tệp V3 đã khóa.
Lượt minh họa ghi trên có SHA-256 của `spark-fit/example.json` là
`bcdeac013598b2287ff33f2bc921d9450c0272ab4a2ec7e2982c5fdd9cb23a36`.
Phần capture đã có trong Git. `verify_full_batch.py` ngoài Git lưu
phép đối chiếu lịch sử với báo cáo batch nghiệm thu. [Script capture](../scripts/checks/capture_spark_fit.py)

## Bài 1 · Tính nhãn

**Đề bài.** Đọc đủ 17 cột của 1213589 trong Notebook 06 rồi tính nhãn của
đơn này, 2707255 và 2053494.

<details><summary>Lời giải</summary>

- 1213589, shipper 2700, nhận 06:37 và giao 08:18 ngày 13/09. Hiệu là
  $1\cdot3600+41\cdot60=6060$ giây. Chia 60 được **101 phút**.
- 2707255, shipper 1514, nhận 09:52 ngày 13/09, giao 18:17 hôm sau.
  Hiệu là $24\cdot60+8\cdot60+25=1945$ phút.
- 2053494, shipper 3418, nhận và giao 15:19 cùng ngày. Có **0 phút**.
  CSV và truy vấn V3 chứa đơn này, nhãn hợp lệ trong `predictions.csv`
  để trống và Silver đưa đơn vào Rejected.

**Đối chiếu.** Hiệu timestamp khớp Silver hoặc nhãn artifact, sai khác 0 phút.
**Phản biện.** Đơn 0 phút có dấu hiệu gì? Có một lượt nhận để tạo feature,
còn độ dài bằng 0 bị loại khỏi nhãn huấn luyện và đánh giá. [Silver](../notebooks/02_transform_silver.ipynb)

</details>

## Bài 2 · Haversine

**Đề bài.** Tính khoảng cách của 1213589 từ GPS nhận (37,54614°, 121,33852°)
đến đích (37,56870°, 121,36001°).

<details><summary>Lời giải</summary>

Đổi độ sang radian theo $\phi=\text{độ}\cdot\pi/180$. Chênh lệch là
$\Delta\phi=0{,}0003937462792499291$ và
$\Delta\lambda=0{,}00037507125625335647$.

$$a=\sin^2(\Delta\phi/2)+\cos\phi_1\cos\phi_2\sin^2(\Delta\lambda/2)
=6{,}086106555756389\cdot10^{-8}.$$

$$d=2(6371{,}0088)\arcsin\sqrt a=3{,}143460307563235\ {\rm km}.$$

**Đối chiếu.** Khớp `accept_to_stop_km` trong sai số $10^{-9}$ km.
**Phản biện.** Đây có phải quãng đường xe chạy? Đây là khoảng cách cung
lớn từ hai điểm GPS. Spark Silver dùng bán kính 6371,0 km. Hai phép đối
chiếu dùng đúng bán kính và điều kiện của từng implementation. [Feature GPS](../src/eta/features.py)

</details>

## Bài 3 · Số đơn chờ

**Đề bài.** Với shipper 2700 ngay trước 06:37 ngày 13/09, tính số đơn chờ.

<details><summary>Lời giải</summary>

Lọc đúng shipper, giữ `accept_ts < q` và đếm 5.064 lượt nhận. Trong đó
5.064 lượt đã đóng với `delivery_ts < q` và thời lượng không âm.
Số đơn còn chờ là $5064-5064=0$. Notebook in khóa và timestamp của
lịch sử gần nhất và bảng các đơn còn chờ. Kiểm tra thêm 2707255 tại giờ
nhận 09:52 cùng ngày cho $433-432=1$ đơn còn chờ của shipper 1514.

**Đối chiếu.** `pending_order_count` bằng 0. **Phản biện.** Có dùng chính
đơn đang dự báo? Lượt nhận tại $q$ nằm ngoài tập $\text{accept}<q$.
Đơn giao đúng $q$ chưa được dùng làm lịch sử. [Điều kiện thời điểm](../src/eta/features.py)

</details>

## Bài 4 · Lịch sử shipper

**Đề bài.** Lấy cùng shipper, tính số giao đã biết, trung bình, nhịp giao và
số phút từ lần giao cuối.

<details><summary>Lời giải</summary>

Có 5.062 lượt giao với thời lượng dương, tổng 1.448.337 phút. Chia 5.062
được 286,1195179771 phút. Trong 7 ngày liền trước, 292 lượt tổng 71.581
phút cho 245,1404109589. Có 285 khoảng giữa hai lượt giao cùng ngày đủ
điều kiện, tổng 4.022 phút cho 14,1122807018. Trong ngày truy vấn chưa có
lượt nhận hay giao nào trước 06:37. Lần giao cuối cách 664 phút và
cách đích hiện tại 0,7639610473 km theo Haversine.

**Đối chiếu.** 21 cột kiểm với phép lọc độc lập và builder, dung sai
tuyệt đối $10^{-8}$. **Phản biện.** Vì sao 5.064 đơn đóng nhưng 5.062
đơn dùng tính trung bình? Lượt giao 0 phút đóng hàng chờ song nhãn dương
mới dùng cho thống kê thời lượng.

</details>

## Bài 5 · AOI và vùng–giờ

**Đề bài.** Tính lịch sử AOI 12916 và vùng 151 tại giờ nhận của 1213589.

<details><summary>Lời giải</summary>

| Nhóm đã giao trước truy vấn | Số đơn | Tổng phút | Trung bình |
| --- | ---: | ---: | ---: |
| AOI 12916 toàn lịch sử | 172 | 40.447 | 235,1569767442 |
| AOI 12916 trong 28 ngày | 2 | 378 | 189 |
| Vùng 151, cùng giờ nhận 06, trong 28 ngày | 3 | 862 | 287,3333333333 |

**Đối chiếu.** Số đếm khớp và trung bình khớp trong dung sai $10^{-8}$.
**Phản biện.** Vùng–giờ này có phải khung 4 giờ ở bài 8? Feature dùng
giờ nhận nguyên và thời điểm giao để chọn lịch sử 28 ngày. Median đối
chứng dùng khung 4 giờ và tập fit.

</details>

## Bài 6 · Vector 21 cột

**Đề bài.** Lập vector theo thứ tự model, chia theo thông tin có lúc nhận và
thống kê chỉ từ lịch sử.

<details><summary>Lời giải</summary>

Năm cột từ thông tin khi nhận gồm vĩ độ 37,56870, kinh độ 121,36001,
loại AOI 1, vùng 151 và $6+37/60=6{,}6166666667$ giờ. Thêm khoảng
cách GPS nhận 3,1434603076 km. Các cột còn lại gồm hàng chờ, courier,
AOI và vùng–giờ được tính bằng các tổng và số đếm ở bài 3–5. Notebook
hiển thị đầy đủ công thức, thời điểm khả dụng, kết quả tính tay, giá trị
builder và median fit theo đúng thứ tự model.

**Đối chiếu.** `direct_features` lọc và cộng theo mỗi nhóm lịch sử. Builder
dùng mảng tích lũy. So sánh cả 21 cột với `equal_nan=True` và
`atol=1e-8, rtol=1e-10`. **Phản biện.** Mốc giao đích được dùng chỗ nào?
Chỉ dùng để gắn nhãn và chấm sau khi đã dựng vector. [Bài 3–6 trong Notebook 06](../notebooks/06_eta_accept.ipynb)

</details>

## Bài 7 · Chia theo thời gian

**Đề bài.** Xếp các đơn vào fit, dừng sớm, conformal hoặc tập chấm.

<details><summary>Lời giải</summary>

| Vai trò | Mốc nhận | Điều kiện nhãn | Kết quả |
| --- | --- | --- | ---: |
| Fit | Trước 30/08 | Giao trước 30/08 | 133.147 |
| Dừng sớm | 30/08 đến trước 06/09 | Giao trước 06/09 | 8.802 |
| Conformal | 06/09 đến trước 13/09 | Giao trước 13/09 | 8.656 |
| Chấm phát triển | 13/09 đến trước 25/09 | Chấm khi có nhãn dương | 12.519 dự đoán, 12.504 nhãn |

Đơn 2962991 nhận 29/08 08:48 và giao 30/08 08:59 nên fit thiếu nhãn.
1393675 và 3402327 nhận trước nhưng giao sau mốc 06/09 và 13/09 tương
ứng. 1213589 có nhãn trong kỳ chấm. 2053494 có truy vấn và thời lượng 0.
CSV có 0 lượt giao đúng các mốc nửa đêm trên. Để kiểm tra dấu nhỏ hơn,
Notebook 06 gọi phép chọn nhãn với giờ giao thật của 1213589, 08:18 ngày
13/09. Ở đúng 08:18 đơn bị loại. Một giây sau đơn được lấy.

**Đối chiếu.** Số dòng khớp `summary.json`. **Phản biện.** Cửa sổ phát
triển có phải holdout độc lập mới? Cửa sổ này đã được xem khi chọn cách
đánh giá và biến thể.

</details>

## Bài 8 · Median vùng–giờ

**Đề bài.** Dùng train thật để dự báo 1213589 theo median vùng 151, khung
04:00–08:00.

<details><summary>Lời giải</summary>

Nhóm có 442 nhãn. Sau khi sắp xếp, phần tử 221 và 222 (đếm từ 1)
đều là 261 phút. Dự báo $(261+261)/2=261$. Sai số là
$|261-101|=160$ phút. Với mẫu lẻ, lấy phần tử đúng giữa. Khi nhóm
thiếu 30 nhãn, source dùng median toàn tập fit.

**Đối chiếu.** Bằng cột `region_hour_p50_minutes` và hàm benchmark.
**Phản biện.** Median có học vùng và giờ đích từ tập chấm không? Các
nhãn dùng để học median đều lấy từ fit. [Baseline vùng–giờ](../scripts/experiments/run_eta_accept_benchmark.py)

</details>

## Bài 9 · Spark Linear Regression

**Đề bài.** Dùng vector mã hóa và hệ số của đơn **2458133**, shipper 3561,
07:54 ngày 01/10. Nhãn test 128 phút.

<details><summary>Lời giải</summary>

Notebook 04 hiển thị ma trận $x_j,w_j,w_jx_j$ của tám cột số và
tất cả phần tử one-hot. Median train điền giá trị thiếu trước khi mã
hóa. Cộng $\sum_jw_jx_j=74{,}37525237717884$ với intercept
$259{,}55790167127105$, rồi clip về giá trị không âm. Kết quả Spark
của lượt batch là **333,93315404844986 phút**.

**Đối chiếu.** Notebook so tổng và `transform` với hai cột dự báo Delta
của đúng run ID. **Phản biện.** Hệ số âm có buộc dự báo âm? Tổng còn
intercept và các hệ số khác. Batch clip kết quả về 0 nếu tổng âm.
[Notebook 04](../notebooks/04_fact.ipynb)

</details>

## Bài 10 · Spark GBT

**Đề bài.** Duyệt cây thật trên cùng đơn 2458133, dùng vector số và hai
chỉ số hạng mục. Tính ba cây đầu rồi cộng hết các cây.

<details><summary>Lời giải</summary>

Mỗi node dùng `x <= threshold` với biến số, hoặc kiểm tra thuộc tập
category trái với biến hạng mục. Khi đến lá, nhân giá trị lá với
`treeWeights[k]`. Ba cây đầu cho
$307{,}9147550912257\cdot1+0{,}13743207766041882\cdot0{,}1
+0{,}13743207766041882\cdot0{,}1=307{,}9422415067578$ phút.
Notebook in mọi phép rẽ và bảng đủ 40 đóng góp. Tổng tính tay là
308,4089469825518 phút. Máy cho **308,4089469825513 phút**.

**Đối chiếu.** So với `gbt.transform()` và `pred_gbt` đã ghi trên Delta.
**Phản biện.** Vì sao không đưa one-hot LR vào GBT? GBT batch dùng
chỉ số `aoi_idx`, `region_idx` với metadata hạng mục do indexer tạo.
[Notebook 04](../notebooks/04_fact.ipynb)

</details>

## Bài 11 · LightGBM

**Đề bài.** Duyệt ba cây đầu của mỗi booster V3 cho 1213589, rồi cộng đủ.

<details><summary>Lời giải</summary>

| Booster | Lá 1 | Lá 2 | Lá 3 | Tổng ba cây | Số cây | Tổng tất cả |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| P10 | 64,81 | 2,5557 | 2,392329 | 69,758029 | 2.000 | 86,8581060771 |
| P50 | 206,89 | −0,2028 | −0,286716 | 206,400484 | 2.000 | 190,0030529700 |
| P90 | 490,6749575531 | 3,6262899817 | −3,1967925382 | 491,1044549966 | 360 | 501,2691612306 |

Các bước rẽ trong Notebook 06 in `split_index`, cột, ngưỡng, hướng
mặc định và lá. Mỗi cây cho đúng một lá theo vector đã điền median.
Tổng lá dùng giá trị trong model dump đã gồm shrinkage. Lượt batch
seed 42 cũng được fit theo L1 để kiểm bằng đúng builder và cửa sổ batch.

**Đối chiếu.** Sai khác V3 lớn nhất dưới $2{,}5\cdot10^{-13}$ phút.
**Phản biện.** Có nhân thêm $\eta=0{,}03$ không? Model đã gộp hệ số đó
vào giá trị lá. Ba cây để minh họa, tổng cuối dùng đủ số cây từng booster.

</details>

## Bài 12 · Quantile và pinball

**Đề bài.** Tính loss từng phân vị cho $y=101$.

<details><summary>Lời giải</summary>

Sau clip 0 và sắp xếp, đơn này giữ nguyên thứ tự 86,8581 / 190,0031 /
501,2692. Với $e=y-\hat y$, dùng $\alpha e$ khi $e\ge0$ và
$(\alpha-1)e$ khi $e<0$. P10 cho $0{,}1(101-86{,}858106)=1{,}414189$.
P50 cho $0{,}5(190{,}003053-101)=44{,}501526$. P90 cho
$0{,}1(501{,}269161-101)=40{,}026916$.

**Đối chiếu.** Bằng các cột pinball tính trên đúng một đơn.
**Phản biện.** Raw P90 có phải hạn cam kết? Hạn minh họa còn cộng
offset conformal một phía. Phân vị phản ánh phân phối đã học.

</details>

## Bài 13 · Conformal

**Đề bài.** Tính offset từ 8.656 nhãn và áp dụng cho 1213589.

<details><summary>Lời giải</summary>

Với mỗi hàng calibration, tính $s_{80}=\max(P10-y,y-P90)$ và
$s_{90}=y-P90$. Ví dụ score âm nghĩa là nhãn nằm về phía trong biên
tương ứng. Notebook 06 in dữ liệu thật của ba hàng đầu. Dãy đầy đủ được
sắp tăng dần. Hạng 1-based là $\lceil8657\cdot0{,}8\rceil=6926$
và $\lceil8657\cdot0{,}9\rceil=7792$. Hai offset lần lượt
17,387886031520594 và 29,949827456114008 phút.

- Cận dưới là $\min(190{,}003053,\max(0,86{,}858106-17{,}387886))$ ≈ 69,470220.
- Cận trên là $\max(190{,}003053,501{,}269161+17{,}387886)$ ≈ 518,657047.
- Hạn P90 là $\max(190{,}003053,501{,}269161+29{,}949827)$ ≈ 531,218989.

Khoảng rộng 449,186827 phút và chứa 101 phút thực tế.
**Đối chiếu.** Hạng, offset và dự đoán khớp artifact với `atol=1e-8`.
**Phản biện.** Có kỳ vọng đúng 80% trên mọi tháng? Biến động phân phối có
thể làm tỷ lệ phủ thay đổi. [Hiệu chỉnh trong source](../src/eta/intervals.py)

</details>

## Bài 14 · Cảnh báo giao trễ

**Đề bài.** Kiểm tra đơn 2707255 tại lúc công bố 10:00 ngày 13/09.

<details><summary>Lời giải</summary>

`09:52 nhận → 10:00 ghi → 15:52 hạn → 18:17 hôm sau giao`.
Hạn là 09:52 + 360 phút. Còn $360-8=352$ phút lúc công bố.
P50 xấp xỉ 1396,61 phút kể từ lúc nhận. Hạn P90 hiệu chỉnh xấp xỉ
3644,05 phút vượt ngưỡng 360 nên bật cờ. Giao thật sau 1945 phút,
vượt hạn 1585 phút, là một TP.

**Đối chiếu.** Mã, timestamp, cờ và nhãn khớp hai ledger. **Phản biện.**
Cờ có cho biết bao nhiêu phần trăm sẽ trễ? Cờ là kết quả so một ETA
hiệu chỉnh với mốc minh họa. [Vòng đời Operations](delivery_operations.md)

</details>

## Bài 15 · Cộng sai số

**Đề bài.** Tính MAE, RMSE, WAPE, ACC@30, ACC@60, median và P90 sai số
tuyệt đối trên sáu đơn đầu tiên có nhãn.

<details><summary>Lời giải</summary>

| Đơn | Actual | P50 | $\lvert e\rvert$ |
| --- | ---: | ---: | ---: |
| 1213589 | 101 | 190,003053 | 89,003053 |
| 1932502 | 69 | 182,602668 | 113,602668 |
| 264781 | 222 | 191,012003 | 30,987997 |
| 4334055 | 80 | 182,602668 | 102,602668 |
| 459451 | 44 | 182,356131 | 138,356131 |
| 459687 | 63 | 181,343753 | 118,343753 |

Cộng trị tuyệt đối được 592,8962702572528. Cộng bình phương được
65462,335991788976. Tổng actual 579. Suy ra MAE = 98,816045,
RMSE = 104,452809 và WAPE = 102,400047%. Có 0/6 sai số ≤30 và
1/6 sai số ≤60. Trung vị của dãy tuyệt đối là 108,102668. P90 nội suy
ở chỉ số $0{,}9(6-1)=4{,}5$, được 128,349942 phút.

**Đối chiếu.** Kết quả trùng hàm metric trên sáu đơn. Toàn bộ 12.504
nhãn có MAE 94,8523433903 và RMSE 271,470261622. **Phản biện.** Dùng
MAE sáu đơn để báo điểm model được không? Đó là mẫu minh họa, báo cáo
chấm toàn bộ cohort. [Đồ thị và sai số từng đơn](../notebooks/06_eta_accept.ipynb)

</details>

## Bài 16 · Precision, recall và FPR

**Đề bài.** Từ 372 dự đoán đã đối soát, lập bảng nhầm lẫn tại mốc 360 phút.

<details><summary>Lời giải</summary>

| | Trễ thật | Trong hạn |
| --- | ---: | ---: |
| Bật cờ | 106 | 189 |
| Tắt cờ | 3 | 74 |

Precision $106/295=35{,}93\%$, recall $106/109=97{,}25\%$,
FPR $189/263=71{,}86\%$, tỷ lệ nền $109/372=29{,}30\%$,
tỷ lệ bật cờ $295/372=79{,}30\%$. Lift là 1,226 lần.

**Đối chiếu.** Số đếm và metric khớp join theo mã đơn và hàm
`deadline_risk_metrics`. **Phản biện.** Recall cao có đủ để kết luận
điều phối hiệu quả? Gần 80% đơn bị gắn cờ. Thử nghiệm hồi cứu đo chất
lượng xếp hạng, chưa đo hiệu quả xử lý đơn trễ. [Rà soát điều phối](independent_review.md)

</details>

<a id="bai17"></a>

## Bài 17 · Protocol P

**Đề bài.** Chọn một courier–ngày thật trong test, có chuỗi ngắn và từ hai
ứng viên ở lần truy vấn. Tính nhãn còn lại và đủ tám feature.

<details><summary>Lời giải</summary>

Ngày 26/09/2022, shipper 1175 giao đơn 2521457 lúc 13:54, tức phút 834
trong ngày. Đây là lần giao đầu tiên của quỹ đạo nên `ndone = 0`.
Có 5 đơn nhận trước lúc này và giao sau. Luật của P giữ hai đơn dưới đây,
còn ba đơn có nhãn 128, 140 và 400 phút bị loại.

| Đơn còn giữ | Giờ nhận | Giờ giao | Nhãn còn lại | Elapsed | Khoảng cách (m) | Rank | AOI |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 569764 | 12:35 | 14:02 | 842 − 834 = 8 | 834 − 755 = 79 | 66,406775 | 0 | 1 |
| 4035308 | 12:36 | 15:34 | 934 − 834 = 100 | 834 − 756 = 78 | 406,910955 | 1 | 14 |

Cả hai dòng có `tmin = 834`, `ntodo = 2`, `ndone = 0`. Haversine từ
tọa độ đơn vừa giao tới hai đích cho `dis`. Sắp `dis` tăng dần cho
`rank`. Tốc độ toàn file là 18.896,333674566606 mét chia 4.903 phút,
được 3,8540350141885797 m/phút. Trong cột PIT của chính truy vấn này
`ntodo_pit = 5`, `rank_pit = 0` và 4, `spd_pit ≈ 4,92839` m/phút.

**Đối chiếu.** So từng số với `paper_protocol.build_samples` và in các
cột PIT tương ứng. **Phản biện.** Vì sao không so MAE 20,7 trực tiếp với
V3? P chấm số phút còn lại sau một lần giao trong cohort theo nhãn.
B/V3 chấm total ETA ở lần nhận. PIT sửa một số biến nhìn trước, giữ
giới hạn chọn cohort và cửa sổ. [Notebook 07](../notebooks/07_eta_paper.ipynb)

</details>

## Bài 18 · Học bằng gradient boosting

**Đề bài.** Trên một dòng fit thật, tính residual, pinball và gradient sau ba
vòng, rồi kiểm tra bước thứ tư.

<details><summary>Lời giải</summary>

Dòng 2217532 có $y=221$ và $F_3=209{,}157448$. Residual
$221-209{,}157448=11{,}842552$. Pinball P50 bằng 5,921276 và
gradient theo dự đoán bằng −0,5. Để giảm loss, cây tiếp theo cộng
một giá trị đã gộp learning rate. Với đơn này, $F_4-F_3=0{,}443914$
phút. Train thật có median 208 phút, minh họa hằng số tối ưu pinball
P50. Notebook so bốn vòng trên năm đơn và dùng các cây đã lưu.

**Đối chiếu.** $F_4-F_3$ khớp lá thứ tư trong sai số $10^{-8}$.
**Phản biện.** Có dựng lại được histogram và quá trình chọn split bằng
phép tính này không? Bài kiểm tra dùng model đã học và minh họa đạo
hàm của objective. LightGBM chọn split và dừng sớm trên các tập riêng
trong lần huấn luyện. [Cấu hình V3](../config/eta-phase1-v3.yaml)

</details>
