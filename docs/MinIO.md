# Đường dữ liệu LaDe trên MinIO

```mermaid
flowchart TB
 CSV["LaDe-D · delivery_yt.csv"] -->|SHA-256| R["raw · MinIO"]
 R -->|Spark S3A| B["Bronze · 17 chuỗi và 4 trường nguồn"]
 B --> S["Silver · thời lượng dương"]
 B --> X["Rejected · lý do loại"]
 S --> D["Vùng · AOI · ngày · giờ · nhân viên SCD2"]
 S --> F["Fact · một đơn"]
 D -->|6 khóa| F
 F --> G["10 bảng chỉ số Gold"]
 D --> G
 B --> E["ETA · phát lại lịch sử và suy luận LightGBM"]
 M["Mô hình khóa trên MinIO và bản gốc cùng SHA-256"] --> E
 E --> P["Replay · state · predictions · metrics"]
 H["Chỉ số lịch sử đã khóa"] --> T["Protocol B · Spark ML · sai số vùng"]
 B & S & D & F & X & G & P & T --> V["Kiểm tra bằng delta-rs và đối chứng"]
 V --> C["Danh mục bất biến"]
 C --> L["Công bố có điều kiện"]
 L -.->|chọn manifest| U["Streamlit · delta-rs và pandas"]
 G & P & T -->|đọc đúng phiên| U
 M -->|suy luận theo yêu cầu| U
```

## Từ mã tới bảng

- `pipeline/publish.py` điều phối bằng Prefect 3.9.8. Thứ tự gọi là bronze, eta, silver, star, aggregates, validate và publish. Tác vụ ETA đọc Bronze, không cung cấp dữ liệu cho Silver. Prefect server tạm trong batch không lưu bền lịch sử UI. Log, mã lượt và manifest là bằng chứng được lưu.
- Warehouse đặt trong bucket lade. Tệp nguồn ở raw/<sha256>/delivery_yt.csv, hợp đồng cột ở src/lakehouse/config.py. CSV chuẩn UTF-8, dấu phẩy, có header. Mã đơn không được trống hay trùng. Nếu vi phạm, toàn lượt thất bại. Nguồn được khóa theo SHA-256. Việc kiểm tra chéo đọc CSV độc lập, ngoài đường biến đổi.
- Bảng nằm ở snapshots/<attempt_id>/<tên bảng>. Không ghi đè, không ghép với đầu bảng của lượt lỗi. Mọi lần ghi mới tạo bảng phiên bản 0. Mỗi mục trong manifest chứa URI, UUID bảng, versions đầu vào, schema Delta, số dòng và SHA-256 từng tệp có hiệu lực. Nhật ký Delta và Parquet giữ nguyên, không VACUUM. Không chia partition theo mã đơn hay chạy OPTIMIZE vì mỗi bảng hiện có ít tệp. Cần đánh giá lại chi phí lưu nhiều bản khi dữ liệu tăng.
- `etl.split_silver` tách lỗi thời điểm trước thời lượng không dương. Đơn qua ngày vẫn hợp lệ. Thời gian nghiệp vụ theo Asia/Shanghai, thời gian công bố theo UTC. `common.courier_history` lấy vùng có nhiều lượt nhận nhất từng ngày, hòa chọn mã nhỏ hơn. Hiệu lực từ ngày bắt đầu đến trước ngày kết thúc. Đây là vùng quan sát theo đơn, không phải hồ sơ điều chuyển nhân sự. Các chiều cùng cấp đường dẫn, dim_date được dùng hai lần. Xem kiểm tra khóa trong pipeline/verify.py.
- `gold.py` nhóm theo vùng, ngày nhận, giờ, nhân viên, nhóm thời lượng, tập nhạy cảm và cân đối ngày. Ngưỡng cố định từ hồ sơ gốc, so sánh lớn hơn 485 phút trước làm tròn. `reference_check.py` đối chiếu theo khóa, mỗi tỷ lệ dùng đúng mẫu số.
- Đường ETA chi tiết là Bronze → parse_lade_frame → build_acceptance_spine → fixed_acceptance_windows → 21 biến → ba bộ cây gốc → hậu xử lý đã khóa → ghép nhãn chấm. Bảng replay chiếu các mốc lịch sử từ Bronze để đối chiếu. Không dùng checkpoint của thử nghiệm phát lại tăng dần GD3. Cấu hình, mô hình và tóm tắt được đưa lên models/<sha256>/. Batch nạp bản gốc đã đối chiếu byte, dashboard nạp từ MinIO.
- `publication.py` dùng khóa thư mục trên volume chung giữa các container cùng dự án Docker. Phạm vi một máy. Tạo manifest sau kiểm tra. Con trỏ _manifest/latest.json dùng If-None-Match hoặc If-Match, mã lần chuyển riêng và đọc lại khi mất ACK. ETag chỉ dùng cho điều kiện ghi. Không có giao dịch ACID liên bảng. Nếu chết sau PUT, đọc lại mã lượt, hash và manifest để xác định trạng thái công bố.
- `dashboard/delta_reader.py` ghim đường dẫn và phiên bản. Streamlit khám phá con trỏ một lần mỗi lần dựng trang. Dữ liệu RAM có hạn 300 giây và khóa theo hash, bảng, URI, phiên bản. Kiểm chữ ký nội dung tệp khi đọc mới có thêm chi phí I/O. Không có máy chủ HDFS, Hive, JDBC hay Spark trong đường truy vấn. Hadoop client, AWS SDK và Delta JAR vẫn cần cho Spark.
- Mô hình quyền hiện dùng tài khoản quản trị của kho riêng cho batch, tài khoản chỉ đọc cho giao diện. Người có quyền quản trị kho vẫn có thể bỏ qua khóa ứng dụng. Không sử dụng cấu hình thử trên mạng công cộng. Kho lưu theo đường dẫn thiếu chức năng tìm kiếm và quản trị tập trung của catalog.
