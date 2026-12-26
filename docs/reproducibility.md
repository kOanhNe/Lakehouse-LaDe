# Tái lập và kiểm toán

## Môi trường

Chạy tại checkout riêng theo README. Dùng hệ thống tệp có đủ chỗ cho nhiều lần ghi. Đầu vào dữ liệu duy nhất là data/delivery_yt.csv. Cấu hình chung trong config. Lưu log theo lần, không gộp số liệu từ các phiên bản khác nhau. Khi kiểm chứng gói mã, so lại file SHA-256 toàn gói trước khi giải nén. Nếu bản sao không có .git, revision sinh ra là archive. Đối chiếu hash mã trong manifest độc lập với Git.

## Kiểm chứng

Sau khi batch công bố thành công, dùng PowerShell, thay RUN_ID bằng mã trên trang Chất lượng. Không dùng tên thư mục mới nhất làm tiêu chí duy nhất.

~~~powershell
python scripts/checks/verify_release.py artifacts/RUN_ID/manifest.json
docker compose run --rm --no-deps -e TLCN_UI_LIVE=1 --entrypoint python batch -m pytest -p no:cacheprovider -q -s
Get-Content -Raw -Encoding UTF8 scripts/checks/reader_access.py | docker compose exec -T dashboard python -
~~~

Lệnh đầu so manifest với file chốt, hash mã và CSV. Lệnh thứ hai chạy cả Spark và các ca UI. Bỏ TLCN_UI_LIVE sẽ bỏ qua phần yêu cầu snapshot thật. Lệnh cuối xác nhận quyền đọc, kiểm bảng và thử quyền ghi trên một khóa ngẫu nhiên. Thành công khi trả AccessDenied cho PUT.

## Đo trên máy riêng

Mỗi lệnh dùng thư mục đầu ra mới. Không chạy benchmark khi đang huấn luyện, cập nhật con trỏ hoặc chạy Spark job khác. Phép đo có một lượt khởi động và năm lần lặp tính thống kê. Trạng thái bộ đệm hệ điều hành chưa được kiểm soát như một thử nghiệm cold cache. Chạy từng dòng, kiểm exit code và summary.csv trước khi rút ra kết luận.

~~~powershell
docker compose run --rm --no-deps --entrypoint python batch -m scripts.bench_semantics --csv /input/delivery_yt.csv --out /artifacts/business
docker compose run --rm --no-deps --entrypoint python batch -m scripts.bench_spark --csv /input/delivery_yt.csv --out /artifacts/Pandas_Spark
docker compose run --rm --no-deps --entrypoint python batch -m scripts.bench_serving --csv /input/delivery_yt.csv --out /artifacts/CSV_Fact_Gold
~~~

- bench_semantics xây dựng lại vùng theo ngày, thay quy tắc hòa, đối chiếu số dư từng ngày và thử các ngưỡng.
- bench_spark đo đọc, parse, làm sạch, dựng SCD2, ghép và tổng hợp trên phép chiếu chung. Spark phải thực thi để đo, chi phí JVM có trường riêng. RSS không đại diện cho số byte dữ liệu hữu ích.
- bench_serving so đầu ra của năm câu hỏi trên CSV cục bộ, Delta Fact và Gold qua MinIO cùng delta-rs. Các dòng total_ gồm thời gian đọc lại cho từng câu hỏi riêng. Không cộng năm số này để ước tính trường hợp chỉ tải một lần. Chi phí lưu nhiều snapshot là ngoại suy khi dung lượng mỗi lượt như nhau. Không suy rộng kết quả sang cụm máy.
- [Thực nghiệm ETA](ml.md) mô tả cách sinh bảng đối chiếu bốn kỳ, ablation, TreeSHAP và tính lại từ dự báo. Với features.parquet vừa sinh, dùng `python -m scripts.bench_correlation --features DUONG_DAN/features.parquet --out DUONG_DAN/W4` trong môi trường ML. So Pearson và Spearman trên cặp hợp lệ, kiểm cả khi bỏ thời lượng trên 1.440 phút. Không kết luận nhân quả.

## Phục hồi có kiểm soát

Chỉ làm trong project bản sao với kho thử riêng và hai lượt batch mới cùng source. Ghi lại latest trước, sau và mọi mã lần thử. Lệnh lỗi giữa chừng phải trả về khác 0, không thay latest. Lệnh recovery tạm đổi con trỏ về phiên bản trước rồi đưa về bản đầu thử nghiệm, nên không dùng trên kho đang phục vụ.

~~~powershell
docker compose run --rm --no-deps -e TLCN_TEST_STOP_AFTER=silver batch
docker compose run --rm --no-deps -e TLCN_TEST_STOP_AFTER=agg_region_daily batch
docker compose run --rm --no-deps -e RECOVERY_PROJECT=disposable --entrypoint python batch -m scripts.checks.recovery --isolated --output /artifacts/recovery
docker compose restart minio dashboard
docker compose ps -a
~~~

Sau khi MinIO healthy, chạy lại phép kiểm tài khoản dashboard. Nếu gián đoạn lúc đang thử chuyển con trỏ, đối soát theo hai manifest thật rồi dùng quy trình hoàn nguyên trong pipeline/README.md khi cần. Các sự cố được tiêm tại ứng dụng. Đây không phải kiểm chứng mọi sự cố phân vùng mạng, mất ổ đĩa hay ACID đa bảng.
