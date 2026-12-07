---
objectives:
  - Tổng hợp khi nào dùng Kafka, khi nào dùng Redis và khi nào kết hợp
  - Nắm danh sách kiểm tra cấu hình và vận hành cho Kafka và Redis trên production
  - Ôn lại 41 case của lab theo từng nhóm vấn đề
---

## Chọn công cụ

![Cây quyết định: cần lưu lịch sử sự kiện, nhiều bên đọc, replay → Kafka; cần giá trị hiện tại nhanh, đếm, khoá, giới hạn → Redis; cả hai → Kafka làm nguồn sự thật, Redis làm view đọc nhanh](/images/diagrams/choose-kafka-redis.svg "Kafka, Redis hay cả hai?")

| Câu hỏi | Kafka | Redis |
|---|---|---|
| Lưu "chuyện gì đã xảy ra" lâu dài, replay được? | ✅ | ⚠️ Streams, giới hạn RAM |
| Nhiều hệ thống cùng tiêu thụ độc lập? | ✅ consumer group | ⚠️ Streams group / Pub/Sub |
| Trả lời "giá trị hiện tại là gì" trong < 1 ms? | ❌ | ✅ |
| Đếm, xếp hạng, đếm unique, toạ độ? | ⚠️ Kafka Streams | ✅ cấu trúc dữ liệu sẵn có |
| Khoá, rate limit, chống trùng? | ❌ | ✅ |
| Thông lượng rất lớn, TB dữ liệu? | ✅ | ❌ |

Ba mẫu kết hợp đã học — **Kafka là nguồn sự thật, Redis là trạng thái đọc nhanh**:

| Mẫu | Kafka làm gì | Redis làm gì | Case |
|---|---|---|---|
| Consumer idempotent | Giao sự kiện at-least-once | Marker `SET NX` chống trùng | C01 |
| Huỷ cache theo sự kiện | Phát `ProductChanged` cho mọi instance | Cache bị evict | C02 |
| Phân tích thời gian thực | Bộ đệm bền vững, replay | ZSET + HLL tổng hợp | C03 |

## Danh sách kiểm tra Kafka

**Producer**

- `acks=all`, `enable.idempotence=true` (mặc định từ Kafka 3.0), `delivery.timeout.ms` hợp lý.
- Chọn **key** theo thực thể cần giữ thứ tự (K02). Không có key thì không có thứ tự.
- Gửi bất đồng bộ có callback, log/metric lỗi (K03). Không fire-and-forget với dữ liệu quan trọng.
- Header cho trace-id, kiểu sự kiện, phiên bản schema (K04).

**Topic**

- Số partition = giới hạn song song của một group; tính trước theo thông lượng mục tiêu, tăng sau sẽ đổi vị trí key (K02).
- `replication.factor=3`, `min.insync.replicas=2` trên cluster thật (lab chỉ có 1 broker).
- `cleanup.policy=compact` cho topic trạng thái (K17); retention phù hợp nhu cầu replay (K14).

**Consumer**

- Coi bản trùng là bình thường → **idempotent** (C01).
- Error handler có giới hạn lần thử + **DLT**, phân loại lỗi không retry, `ErrorHandlingDeserializer` cho poison pill (K08).
- Lỗi tạm thời phổ biến và không cần thứ tự → retry topic không chặn (K09).
- Theo dõi **consumer lag** và cảnh báo (K16). Lag tăng đều = thiếu consumer hoặc xử lý chậm.
- Xử lý theo lô khi ghi ra hệ thống ngoài (K06, C03).
- Exactly-once chỉ trong Kafka (K10); tác động bên ngoài cần idempotency hoặc outbox.

## Danh sách kiểm tra Redis

**Dữ liệu và bộ nhớ**

- Mọi key cache/tạm có **TTL**; thêm **jitter** chống avalanche (R10).
- Đặt `maxmemory` và `maxmemory-policy` (`allkeys-lru` cho cache thuần, `noeviction` nếu Redis chứa dữ liệu không được mất).
- Tránh **big key** (Hash/ZSET hàng triệu phần tử, String hàng MB) và **hot key**; theo dõi bằng `redis-cli --bigkeys`, `--hotkeys`.
- Chọn cấu trúc phù hợp: HLL / Bitmap tiết kiệm bộ nhớ hàng trăm lần (R06, R07).

**Lệnh và hiệu năng**

- **Không** `KEYS *`, `FLUSHALL` trên production — dùng `SCAN`, `UNLINK` (R20). Có thể `rename-command` để chặn.
- Gộp lệnh bằng pipeline (R16); thao tác đọc–quyết định–ghi dùng Lua hoặc WATCH (R15, R17).
- Lua script ngắn — script chạy là cả Redis đứng chờ.
- Theo dõi `SLOWLOG`, `INFO stats` (hit ratio = `keyspace_hits / (hits + misses)`), độ trễ (`--latency`).

**Độ tin cậy**

- Khoá phân tán: token + Lua unlock + TTL; dữ liệu quan trọng thì thêm fencing token hoặc ràng buộc DB (R11).
- Pub/Sub và keyspace event có thể mất message (R13, R18); việc quan trọng dùng Streams hoặc Kafka (R14).
- Bật AOF (`appendfsync everysec`) hoặc RDB tuỳ mức chấp nhận mất dữ liệu; Sentinel hoặc Cluster cho HA.
- Quyết định rõ **fail-open / fail-closed** khi Redis không phản hồi (rate limit, cache).

## Ôn tập 41 case

| Nhóm vấn đề | Case |
|---|---|
| Gửi/nhận, key, partition, header | K01, K02, K03, K04, K18 |
| Consumer group, batch | K05, K06 |
| Offset, replay | K07, K14 |
| Lỗi, retry, DLT | K08, K09 |
| Transaction, exactly-once | K10 |
| Mẫu giao tiếp | K11, K12, K13 |
| Xử lý luồng, compaction, quản trị | K15, K16, K17 |
| Cấu trúc dữ liệu Redis | R01–R08, R20 |
| Cache | R09, R10, R19 |
| Đồng thời và nguyên tử | R11, R15, R16, R17 |
| Giới hạn tốc độ | R12 |
| Nhắn tin trong Redis | R13, R14, R18 |
| Kafka + Redis | C01, C02, C03 |

Mọi case đều có ảnh kết quả ở trang [Phòng lab](/lab).

## Dự án cuối khóa

Xây dựng **hệ thống đặt vé sự kiện** dùng lại các mẫu trong khóa học:

1. `POST /tickets/{event}/buy` — rate limit theo user (R12), trừ vé nguyên tử bằng Lua và chặn mua trùng (R17).
2. Mỗi lần mua thành công → sự kiện `TicketPurchased` lên Kafka, key = `eventId` (K02).
3. Service thanh toán tiêu thụ với retry topic + DLT (K09) và consumer idempotent (C01).
4. Service thống kê: bảng sự kiện bán chạy (ZSET) + số người mua duy nhất (HLL) (C03).
5. Giá vé thay đổi → `PriceChanged` → huỷ cache trang sự kiện ở mọi instance (C02).
6. Dashboard theo dõi consumer lag (K16) và tỉ lệ cache hit.

```quiz
[
  {"q": "Trong các mẫu kết hợp của khóa học, vai trò thường thấy của Kafka và Redis là?", "options": ["Redis là nguồn sự thật, Kafka là cache", "Kafka là nguồn sự thật (log sự kiện), Redis giữ trạng thái đọc nhanh", "Cả hai đều là cache", "Kafka thay thế hoàn toàn Redis"], "answer": 1, "explain": "Kafka bền vững, replay được; Redis trả lời nhanh."},
  {"q": "Lệnh nào nên tránh trên Redis production?", "options": ["SCAN", "UNLINK", "KEYS *", "EXPIRE"], "answer": 2, "explain": "KEYS duyệt toàn bộ keyspace và chặn Redis."},
  {"q": "Chỉ số quan trọng nhất để biết consumer Kafka có theo kịp không?", "options": ["Số topic", "Consumer lag", "Số broker", "Kích thước message"], "answer": 1, "explain": "Lag tăng đều nghĩa là consumer chậm hơn producer."},
  {"q": "Nhu cầu 'đếm số người dùng khác nhau mỗi ngày với hàng chục triệu user, chấp nhận sai ~1%' nên dùng?", "options": ["Kafka topic", "Redis Set", "Redis HyperLogLog", "Redis List"], "answer": 2, "explain": "HLL tối đa ~12 KB mỗi key."}
]
```
