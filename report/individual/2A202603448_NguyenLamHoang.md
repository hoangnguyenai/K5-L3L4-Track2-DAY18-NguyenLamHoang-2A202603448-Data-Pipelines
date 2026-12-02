# Báo cáo cá nhân — Lab 18 Data Pipelines

## 1. Thông tin

| Mục | Thông tin |
|---|---|
| Họ và tên | Nguyễn Lâm Hoàng |
| MSSV | 2A202603448 |
| Khóa, cấp độ và track | K5, L3/L4, Track 2 |
| Repo bài nộp | [K5-L3L4-Track2-DAY18-NguyenLamHoang-2A202603448-Data-Pipelines](https://github.com/hoangnguyenai/K5-L3L4-Track2-DAY18-NguyenLamHoang-2A202603448-Data-Pipelines) |
| Commit được nộp | Commit Lab 18 chứa code, báo cáo và log kiểm thử trên [nhánh `main`](https://github.com/hoangnguyenai/K5-L3L4-Track2-DAY18-NguyenLamHoang-2A202603448-Data-Pipelines/commits/main/) |
| Môi trường | Windows 10 (build 19045), Python 3.12.10, pytest 8.4.2 |

## 2. Tóm tắt cách làm

Bài thực hành dùng dữ liệu vận đơn LogiX-VN để theo dõi thay đổi từ cơ sở dữ liệu nguồn đến bảng tổng hợp COD. M1 đọc WAL để đối chiếu lịch sử CDC với ảnh chụp batch. M2 dùng transactional outbox để ghi vận đơn và sự kiện trong cùng transaction, rồi route sự kiện theo khóa vận đơn. M3 nạp dữ liệu CDC vào broker mô phỏng và dùng bốn lượt đối chứng để đo hành vi của merge và append khi consumer crash trước lúc commit offset. M4 đo WAL giữ lại khi connector dừng. M5 kiểm tra schema mới có cho phép consumer đọc dữ liệu cũ hay không.

Nguồn và sink dùng SQLite trong bộ nhớ. Engine mô phỏng WAL, replication slot, Kafka broker và Schema Registry theo phạm vi của đề. Các phép đo được thực hiện trên mô phỏng cục bộ.

## 3. Kết quả và bằng chứng

Các phép kiểm được chạy từ thư mục gốc trên PowerShell. Smoke run hoàn tất cả năm milestone. FROZEN xác nhận **17/17 file khóa** khớp bản phát hành. Autograder đạt **10/10**, bộ edge và FROZEN đạt **18/18**, còn toàn bộ bộ test đạt **33/33**. Xem [code](../../lab/src/template.py), [log core](../../lab/results/pytest-core.txt) và [log edge/FROZEN](../../lab/results/pytest-edge.txt).

```powershell
.\.venv\Scripts\python.exe lab/tools/check_frozen.py
.\.venv\Scripts\python.exe lab/src/template.py
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -q
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests -q
```

### M1 — Delete Visibility

Replication slot được tạo ở LSN 0 trước khi nạp 10 vận đơn. Sau khi xóa cứng `LX-DEL-001`, batch trả về 9 vận đơn. Batch chỉ đọc trạng thái hiện tại nên bỏ lỡ cả dòng đã xóa lẫn lần `LX-HOP-001` chuyển sang `DELIVERY_FAILED`.

CDC trả về đủ chuỗi `CREATED` → `IN_TRANSIT` → `DELIVERY_FAILED` → `COD_COLLECTED` theo thứ tự LSN. Với `LX-DEL-001`, CDC ghi nhận một sự kiện `op=d` và một tombstone có `value=None`. [Hai test M1 trong log core](../../lab/results/pytest-core.txt)

### M2 — Transactional Outbox

Ở lượt ghi thành công, `cod_shipments` và `outbox_events` mỗi bảng có một dòng. Ở lượt tiêm lỗi sau khi insert vận đơn, transaction rollback và cả hai bảng đều rỗng.

Lượt thử routing gửi sự kiện vào topic `logix.outbox.event.Shipment` với key `LX-REPORT-1` và hai header `event_id=evt-report-1`, `event_type=ShipmentCreated`. Các sự kiện dùng chung `aggregateid` được đưa vào cùng partition, giữ được thứ tự gửi của vận đơn đó. [Ba test M2 trong log core](../../lab/results/pytest-core.txt)

### M3 — Crash-and-Replay Proof

Mỗi lượt dùng broker và sink mới, cùng dữ liệu đầu vào. Ở hai lượt tiêm lỗi, consumer crash ngay sau khi xử lý thông điệp thứ tư và trước khi commit offset. Lần chạy tiếp giữ lại sink và consumer group để đọc lại batch từ offset đã commit trước đó.

| Lượt chạy | Số dòng | Tổng COD (đồng) | SHA-256 |
|---|---:|---:|---|
| Merge không crash (golden) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge sau crash và replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append không crash | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append sau crash và replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Merge khớp golden ở cả ba chỉ số. Khóa `shipment_id` và kiểm tra LSN giúp ghi lại cùng một sự kiện mà vẫn giữ đúng trạng thái cuối. Dấu LSN của lệnh xóa ngăn sự kiện cũ làm xuất hiện lại vận đơn đã xóa.

Append đã có 12 dòng khi chạy bình thường vì lưu thêm dòng cho các sự kiện tạo và cập nhật, kể cả sự kiện gửi lại, đồng thời bỏ qua lệnh xóa. So với baseline append, riêng lần replay làm tăng **4 dòng** và **3.050.000 đồng**. [Hai test M3 trong log core](../../lab/results/pytest-core.txt). [Test tombstone, LSN và append baseline](../../lab/results/pytest-edge.txt).

### M4 — Replication Slot Hygiene

Khi connector tạm dừng và nguồn có thêm 12 lượt ghi, WAL lag đo được là **50.918 byte**, vượt ngưỡng **32.768 byte**. Sau khi resume, heartbeat đẩy vị trí xác nhận về LSN mới nhất và lag trở về **0 byte**. Sau khi drop slot và reclaim, WAL còn giữ lại là **0 byte**. Drop slot phù hợp với trường hợp dừng lâu dài và đã quyết định bỏ vị trí đọc của slot đó. [Test M4 trong log core](../../lab/results/pytest-core.txt)

### M5 — Schema Evolution BACKWARD

| Schema thử | Kết quả | Lý do |
|---|---|---|
| v1 | Đăng ký phiên bản 1 | Schema đầu tiên của subject |
| v2 | Đăng ký phiên bản 2 | Trường `cod_fee_vnd` có giá trị mặc định `0` |
| v3 | Từ chối | `customs_clearance_code` bắt buộc và thiếu giá trị mặc định |
| v4 | Từ chối | `cod_amount_vnd` đổi kiểu từ `int` sang `string` |

Registry còn đúng hai phiên bản sau bốn lần thử. Phép kiểm áp dụng quy tắc BACKWARD giản lược của lab. [Hai test M5 trong log core](../../lab/results/pytest-core.txt)

Phạm vi báo cáo gồm năm milestone core. Phần Docker/dbt là nội dung tham khảo tùy chọn.

## 4. Quyết định kỹ thuật

Consumer ghi sink trước và chỉ commit offset kế tiếp của từng partition sau khi xử lý xong batch. Cách này giữ khả năng xử lý lại khi có gián đoạn trước commit. Đổi lại, sink phải chịu được sự kiện lặp. Merge dùng LSN để giữ trạng thái mới nhất theo vận đơn, còn append phù hợp khi mục đích là lưu lịch sử sự kiện và đã có cách xử lý bản lặp ở bước sau. Kết quả của M3 xác nhận trạng thái cuối trong mô phỏng với dữ liệu thử nghiệm.

## 5. Khó khăn và cách xử lý

- Python 3.12 trên máy chưa có pytest. Lệnh `python -m pytest --version` báo `No module named pytest`. Cài requirements vào `.venv` và chạy lại các phép kiểm bằng Python của môi trường này.
- Tombstone có `value=None`. Consumer vẫn tính thông điệp và theo dõi offset của partition, đồng thời bỏ qua bước ghi sink. Test batch chỉ có tombstone xác nhận offset được commit và sink vẫn có 0 dòng.
- Để đo riêng ảnh hưởng của replay, lượt append có crash được so với append không crash trên cùng bộ dữ liệu. Phần tăng thêm do replay là 4 dòng.

## 6. Tự đánh giá và sử dụng AI

| Checkpoint | Kết quả tự kiểm |
|---|---|
| CP0 | Smoke hoàn tất, FROZEN khớp 17/17 |
| CP1 | Batch và CDC thể hiện đúng khác biệt, core 2/2 |
| CP2 | Commit, rollback và routing đều đạt, core 3/3 |
| CP3 | Merge khớp golden và append tăng 4 dòng khi replay, core 2/2 |
| CP4 | Alert kích hoạt và số đo hồi phục về 0, core 1/1 |
| CP5 | Chấp nhận v1/v2 và từ chối v3/v4, core 2/2 |

ChatGPT hỗ trợ phần code và báo cáo. Kết quả được kiểm tra bằng pytest và đối chiếu bốn lượt M3.

## 7. Tài liệu tham khảo

- [Hướng dẫn thực hành Lab 18](../../docs/student_guide.md)
- [Checkpoints](../../docs/CHECKPOINTS.md) và [rubric](../../docs/RUBRIC.md)
- [Phạm vi mô phỏng và tài liệu tham khảo của lab](../../docs/references/README.md)
