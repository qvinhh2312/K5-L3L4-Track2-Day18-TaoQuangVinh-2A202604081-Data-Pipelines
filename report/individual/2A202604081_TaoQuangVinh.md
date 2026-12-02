# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Tạo Quang Vinh
- MSSV: 2A202604081
- Lớp: L3B
- Repo bài nộp: https://github.com/qvinhh2312/K5-L3L4-Track2-Day18-TaoQuangVinh-2A202604081-Data-Pipelines
- Commit được nộp: 7d3850f 
- Môi trường: Python 3.12.5, Windows 11 (10.0.26200); pytest 8.4.2, pluggy 1.7.0, iniconfig 2.3.1, packaging 26.4, colorama 0.4.6, Pygments 2.21.0

## 2. Tóm tắt cách làm

Bài mô phỏng đường đi của dữ liệu COD (thu hộ) của LogiX-VN: **bảng nghiệp vụ → WAL → CDC → Kafka → sink phân tích**. Tôi chỉ sửa `lab/src/template.py` (7 hàm TODO), giữ nguyên engine, dữ liệu và bộ test (FROZEN OK: 17/17 file khóa khớp).

- **M1** cho thấy vì sao cần CDC: batch hằng đêm chỉ đọc trạng thái hiện tại, còn log CDC giữ cả lịch sử.
- **M2** giải quyết dual write: ghi đơn hàng và sự kiện outbox trong một transaction, rồi định tuyến sự kiện theo `aggregateid`.
- **M3** là phần chính: consumer có thể chết trước khi commit offset, nên sự kiện được giao *ít nhất một lần* và sink phải chịu được việc nhận lại.
- **M4** là vệ sinh replication slot: connector dừng thì WAL bị giữ lại và phình ra.
- **M5** là kiểm tra tương thích BACKWARD khi schema thay đổi.

**Vì sao cần bốn lượt đối chứng ở M3.** Nếu chỉ so "append có crash" với golden, tôi sẽ thấy lệch nhưng không biết lệch do đâu. Có hai nguyên nhân độc lập: (a) kiểu sink append không khử trùng và không xử lý delete; (b) replay ghi lại các thông điệp đã xử lý. Bốn lượt (merge/append × không crash/crash) tách hai nguyên nhân này: so append-không-crash với golden cho ảnh hưởng của kiểu sink; so append-crash với append-không-crash cho phần tăng thêm riêng do replay.

**Giới hạn của mô phỏng.** Engine dùng SQLite trong RAM; WAL, replication slot, broker và registry đều là mô hình giảng dạy. Không có Postgres, Kafka hay Debezium thật; không có nhiều consumer, rebalance, mất mạng hay lỗi ghi một phần ở sink. Kết quả chứng minh logic (thứ tự ghi–commit, idempotency, quy tắc tương thích), không phải chứng minh vận hành production. Bộ kiểm schema cũng chỉ là tập quy tắc BACKWARD giản lược.

## 3. Kết quả và bằng chứng

- Code: [template.py](../../lab/src/template.py)
- Log autograder: [pytest-core.txt](../../lab/results/pytest-core.txt) — 10 passed
- Log test biên và FROZEN: [pytest-edge.txt](../../lab/results/pytest-edge.txt) — 18 passed

### M1 — Delete Visibility

- Commit: 18cc3cc
- Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q`
- Quan sát: `batch_saw_delete=False`, `batch_saw_intermediate_failed=False`; CDC có 1 sự kiện delete, 1 tombstone; trạng thái của LX-HOP-001: CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED.
- Giải thích: Hàm tạo replication slot ở LSN 0 *trước* mọi lần ghi, rồi nạp seed, cập nhật LX-HOP-001 qua ba trạng thái và hard-delete LX-DEL-001. Batch hằng đêm (`extract_nightly_batch`) chỉ `SELECT` bảng ở thời điểm chạy: dòng đã xóa không còn nên không thể xuất hiện, và LX-HOP-001 chỉ còn trạng thái cuối COD_COLLECTED nên DELIVERY_FAILED biến mất. CDC đọc từ WAL, nơi mỗi thay đổi đã commit là một bản ghi, nên giữ đủ bốn trạng thái và cả lần xóa. Với một lần xóa, CDC phát hai thứ khác nhau: **sự kiện delete** (`op='d'`, có `before`, `after=null`) cho consumer biết *cái gì* bị xóa; **tombstone** (key giữ nguyên, `value=None`) là tín hiệu cho Kafka log compaction được phép dọn mọi bản ghi cũ của key đó. Vì tombstone không có payload, code phải kiểm `value is None` trước khi truy cập `value["op"]`/`["after"]`.

### M2 — Transactional Outbox

- Commit: 7d86251
- Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q`
- Quan sát: ghi thành công có 1 dòng ở mỗi bảng; tiêm lỗi giữa hai lần ghi thì cả hai bảng 0 dòng; topic `logix.outbox.event.Shipment`, key là aggregateid, headers có `event_id` và `event_type`.
- Giải thích: **Dual write** là ghi vào hai hệ thống (DB và message broker) mà không có transaction chung: nếu chết giữa chừng thì hoặc có đơn mà không có sự kiện, hoặc có sự kiện cho đơn không tồn tại. Outbox chuyển bài toán về một DB duy nhất: `write_order_and_outbox_atomic` chèn `cod_shipments` và `outbox_events` trong cùng `with db.transaction():`; khi `fail_after_order=True` tôi ném `RuntimeError` sau lần ghi đầu, transaction rollback nên cả hai bảng rỗng. Phần chuyển sự kiện ra Kafka tách riêng (`route_outbox_event`, mô phỏng Debezium Outbox Event Router): topic dựng từ `aggregatetype`, **key = `aggregateid`** để mọi sự kiện của một vận đơn băm vào cùng partition và giữ thứ tự, payload được parse từ JSON, còn `event_id`/`event_type` đặt vào headers để consumer khử trùng mà không phải mở payload.

### M3 — Crash-and-Replay Proof

- Commit: df1aa71
- Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m3 -q`
- Crash sau 4 thông điệp, trước khi commit offset.

| Lượt | Số dòng | Tổng COD (đồng) | SHA-256 |
|---|---:|---:|---|
| Merge, không crash (golden) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge, crash và replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append, không crash | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append, crash và replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

- Giải thích:
  - **Vì sao merge khớp golden.** Sink merge upsert theo `shipment_id` kèm điều kiện `excluded.last_lsn >= last_lsn`, và ghi nhớ LSN của lần xóa để một bản ghi cũ không "hồi sinh" dòng đã xóa. Ghi lại cùng một sự kiện nhiều lần cho cùng trạng thái cuối, nên replay 4 thông điệp (và cả dòng LSN 109 bị lặp sẵn trong dữ liệu) không đổi kết quả: 5 dòng, 2.650.000 đồng, cùng SHA-256 với golden.
  - **Phần lệch do append (không liên quan crash).** Append-không-crash so với golden: 12 dòng thay vì 5 (+7), 7.850.000 thay vì 2.650.000 (+5.200.000 đồng). Sink append chèn mù mọi `c/u/r` thành dòng mới, không dedupe theo khóa và bỏ qua `d`, nên lịch sử cập nhật và dòng đã xóa vẫn nằm trong bảng. Đây là hệ quả của *thiết kế sink*, không phải của replay.
  - **Phần tăng thêm do replay.** Append-crash so với append-không-crash: 16 so với 12 dòng, tức `replay_extra_rows = 4` (+3.050.000 đồng, 10.900.000 − 7.850.000). Đúng bằng 4 thông điệp đã ghi vào sink trước khi crash và được xử lý lại vì offset chưa commit. Hash khác cả golden lẫn baseline nên `append_corrupted=True`.
  - **Thứ tự ghi sink rồi mới commit offset.** `consume_batch_with_sink` ghi từng thông điệp vào sink, chỉ commit `offset + 1` cho từng partition sau khi cả batch xong; crash giả lập (`SimulatedCrashError`) được ném *trước* bước commit. Nếu commit trước, crash giữa chừng sẽ làm mất dữ liệu (at-most-once); ghi trước thì tệ nhất là nhận lại (at-least-once), và merge idempotent biến "nhận lại" thành vô hại. Tombstone (`value=None`) được đếm nhưng không chạm sink.

### M4 — Replication Slot Hygiene

- Commit: c4a5c52
- Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m4 -q`
- Quan sát: lag khi connector dừng 50.918 byte (ngưỡng 32.768), `alert_triggered=True`; sau heartbeat lag 0; sau drop slot và reclaim retained WAL 0.
- Giải thích: Replication slot đánh dấu vị trí WAL mà consumer đã xác nhận (`confirmed_flush_lsn`); nguồn không được dọn WAL phía sau vị trí đó. Khi connector dừng nhưng nguồn vẫn ghi (ở đây 12 lần ghi nhiễu × 4.096 byte, ngoài publication nên connector không có gì để đọc), `confirmed_flush_lsn` đứng yên và lượng WAL phải giữ tăng lên (50.918 byte > ngưỡng 32.768 → cảnh báo). Ở production, WAL không được dọn có thể làm đầy đĩa và kéo sập DB nguồn. **Heartbeat** dùng khi connector sống lại và cần nhích LSN qua phần WAL không thuộc CDC: lag về 0 mà slot và luồng CDC vẫn nguyên. **Drop slot + reclaim** dùng khi luồng CDC không còn cần (connector bị gỡ hoặc ngừng dài hạn): WAL giữ lại về 0, nhưng cái giá là mất vị trí đọc, nên sau này phải snapshot lại để dựng lại trạng thái, và mọi thay đổi trong lúc không có slot sẽ không được CDC bắt.

### M5 — Schema Evolution BACKWARD

- Commit: 7d3850f
- Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m5 -q`
- Quan sát: v1 được chấp nhận (version 1); v2 được chấp nhận (version 2); v3 bị từ chối: "New required field 'customs_clearance_code' has no default"; v4 bị từ chối: "Field 'cod_amount_vnd' changed type from 'int' to 'string'"; registry còn 2 version.
- Giải thích: **BACKWARD** nghĩa là consumer dùng schema *mới* vẫn đọc được dữ liệu do producer viết bằng schema *cũ*; vì vậy có thể nâng cấp consumer trước. v2 thêm `cod_fee_vnd` có `default: 0` nên dữ liệu cũ thiếu trường này vẫn đọc được. v3 thêm `customs_clearance_code` bắt buộc mà không có default: dữ liệu cũ không có giá trị nào để điền. v4 đổi `cod_amount_vnd` từ `int` sang `string`: dữ liệu cũ không đọc đúng kiểu. Schema bị từ chối không được đăng ký, nên version chỉ tăng khi tương thích (registry dừng ở 2). Bộ kiểm này giản lược: chỉ xét "thêm trường bắt buộc không default" và "đổi type"; không xét xóa trường, đổi tên/alias, type promotion (vd. int→long), union, nested record, và không thay thế Avro/Schema Registry production.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Bỏ qua. Phần này không có test, không cộng điểm và không phải stack đã nghiệm thu; toàn bộ bằng chứng ở trên đến từ engine mô phỏng trong repo.

## 4. Quyết định kỹ thuật

**Quyết định: ở M3, commit offset một lần sau khi cả batch đã ghi sink, và dựng broker/sink mới cho mỗi lượt chạy.**

- Đầu vào: các sự kiện CDC trong `logix_cod_events.jsonl`, đã nạp vào topic 6 partition, và `crash_after_n=4`. Đầu ra: số dòng, tổng COD và SHA-256 của sink cho từng lượt, cùng `merge_matches_golden`, `append_corrupted`, `replay_extra_rows`.
- Lý do: commit sau khi ghi giữ ngữ nghĩa at-least-once và làm crash "ngay trước commit" tái hiện được chính xác. Broker/sink mới cho mỗi lượt tránh việc một lượt ảnh hưởng lượt khác, nên bốn con số đối chứng so sánh được với nhau. Khi crash, lượt chạy lại dùng *cùng* broker và sink, chỉ khác là bỏ `crash_after_n`, giống như một consumer khởi động lại và đọc từ offset chưa commit.
- Đánh đổi: commit theo cả batch khiến crash buộc xử lý lại toàn bộ batch chưa commit (nhiều dòng thừa hơn với sink không idempotent), đổi lại logic đơn giản và an toàn. Giải pháp thay thế là commit theo từng thông điệp hoặc nhóm nhỏ, giảm lượng replay nhưng tăng số lần commit.
- Khác biệt với production: transaction của Kafka chỉ cho exactly-once trong luồng Kafka → Kafka (đọc, xử lý, ghi lại topic và commit offset cùng một transaction); nó không tự gộp việc ghi vào database sink bên ngoài với commit offset. Với sink ngoài, production thường dùng một trong hai cách: ghi idempotent (upsert theo khóa tự nhiên hoặc `event_id`, như sink merge ở đây), hoặc lưu offset ngay trong sink, cùng transaction với dữ liệu, rồi khi khởi động lại thì đọc tiếp từ offset đó. Ngoài ra, production còn có sink lỗi một phần, nhiều consumer cạnh tranh partition và rebalance; engine mô phỏng chỉ có một consumer, một tiến trình và crash được chèn đúng một chỗ.

## 5. Khó khăn và cách xử lý

Các điểm dễ sai đã được xử lý trong code (nêu để đối chiếu, không phải lỗi đã gặp): tạo slot ở LSN 0 trước mọi lần ghi ở M1 để CDC thấy đủ lịch sử; kiểm `value is None` cho tombstone trước khi đọc payload; ném crash trước bước commit offset ở M3; không đăng ký schema bị từ chối ở M5.

## 6. Tự đánh giá và sử dụng AI

- Công cụ AI: Claude .
- Phạm vi hỗ trợ: đọc repo và lập checkpoint; hướng dẫn; giải thích khái niệm; dựng khung báo cáo; giải thích dựa trên code, dữ liệu và log trong repo.
- Việc tôi tự kiểm chứng: `python lab/tools/check_frozen.py` báo FROZEN OK (17/17); smoke `python lab/src/template.py` chạy sạch; log `pytest-core.txt` (10 passed) và `pytest-edge.txt` (18 passed) là log chạy thật; các con số M3 khớp với hành vi mong đợi (golden 5 dòng/2.650.000 đồng; append 12 → 16 dòng; chênh 3.050.000 đồng bằng đúng 4 thông điệp bị nhận lại). 
- Tự đánh giá từng CP theo docs/RUBRIC.md:
  - CP1 (15): đạt theo log M1 — batch không thấy LX-DEL-001 và DELIVERY_FAILED; CDC có delete, tombstone và đủ trạng thái.
  - CP2 (20): đạt theo log M2 — atomic hai bảng, rollback khi lỗi, topic/key/headers đúng.
  - CP3 (35): đạt cả hai tiêu chí bắt buộc — merge khớp golden; append tăng 12 → 16 dòng khi replay 4 thông điệp.
  - CP4 (15): đạt — lag 50.918 > 32.768, heartbeat về 0, drop+reclaim về 0.
  - CP5 (15): đạt — v1, v2 chấp nhận; v3, v4 bị từ chối kèm tên trường.
  - Chưa nắm chắc/giới hạn: mọi kết luận chỉ đúng trong engine mô phỏng; tôi chưa vận hành Postgres/Kafka/Debezium thật; bộ kiểm schema là bản giản lược. 

## 7. Tài liệu tham khảo

- Tài liệu trong repo: `README.md`, `docs/CHECKPOINTS.md`, `docs/RUBRIC.md`, `docs/SUBMISSION.md`, `docs/references/README.md`.
- [PostgreSQL — Logical decoding](https://www.postgresql.org/docs/current/logicaldecoding-explanation.html)
- [Debezium — Outbox Event Router](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html)
