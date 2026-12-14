# Kiểm kê trước Silver

[Notebook 00](../notebooks/00_data_audit.ipynb) đọc từng cột dạng chuỗi, kiểm checksum nguồn và tạo cờ chất lượng trên tất cả các dòng. [Đối soát độc lập](../scripts/checks/doi_soat_nghiep_vu.py) nhóm sau khi kiểm hai mốc thời gian.

~~~powershell
docker compose exec -T jupyter python -m scripts.checks.doi_soat_nghiep_vu --threshold 485 --output reports/tlcn-runs/audit.json --hinh reports/tlcn-runs/charts
~~~

Đặt ngưỡng theo bảng pipeline_run_info. Chọn đường dẫn đầu ra mới. Cờ có thể chồng lấn nên không cộng các nhóm lỗi để suy ra số đơn bị loại.

| Điều kiện | Cách xử lý |
|---|---|
| Mã trống, trùng hoặc sai thứ tự 17 cột | Dừng trước khi ghi Bronze |
| Thiếu mốc hoặc giao không sau nhận | Rejected ghi lý do. Trên nguồn hiện có 369 dòng bằng 0 |
| Nhận và giao khác ngày | 2.987 đơn, bao gồm 337 đơn có thời lượng tối đa 24 giờ |
| Trên 24 giờ | 2.650 đơn. Giữ để tính chỉ số và so độ nhạy |
| GPS nhận không hợp lệ | 2.424 dòng nguồn. Kiểm tra thời lượng riêng, không loại chỉ vì thiếu tọa độ |

Mỗi ngày phân tích dùng giờ Yên Đài. Thời gian giao qua tháng 11 vẫn được tính cho những đơn nhận trong tháng 10. Kiểm tra SCD2 trên Silver giúp tránh trộn số shipper từ toàn bộ CSV với những người có đơn hợp lệ.

- [Data card LaDe-D cho dữ liệu giao hàng](https://huggingface.co/datasets/Cainiao-AI/LaDe-D)
- [Data card LaDe và các bài toán benchmark](https://huggingface.co/datasets/Cainiao-AI/LaDe)
- [Mã benchmark của tác giả](https://github.com/wenhaomin/LaDe)
- [Website LaDe](https://cainiaotechai.github.io/LaDe-website/)
- [Bài báo LaDe](https://arxiv.org/abs/2306.10675)
