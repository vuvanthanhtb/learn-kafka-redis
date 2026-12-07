---
objectives:
  - Hiểu vì sao at-least-once của Kafka dẫn tới xử lý trùng và vì sao consumer phải idempotent
  - Chống trùng bằng marker SET NX trong Redis theo eventId (case C01)
  - Xử lý đúng trường hợp lỗi giữa chừng: xoá marker để lần giao sau xử lý lại
---

## Vì sao có bản trùng?

Ở các bài trước ta đã gặp nhiều tình huống một bản ghi được giao **nhiều lần**:

- Consumer xử lý xong nhưng crash trước khi commit offset (at-least-once, bài K07).
- Rebalance giữa chừng — partition chuyển sang consumer khác, đọc lại từ offset đã commit.
- Producer phía trên gửi lại cùng một sự kiện (retry ở tầng nghiệp vụ, người dùng bấm hai lần).
- Replay có chủ đích (bài K14).

Exactly-once của Kafka (bài K10) không giúp được khi tác động là **ghi ra ngoài Kafka** (DB, Redis, gửi email). Cách bền vững là **consumer idempotent**: xử lý một sự kiện 1 lần hay 10 lần cho cùng kết quả.

![Ba bản giao của cùng eventId: bản đầu SET NX thành công → cộng số dư; hai bản sau SET NX thất bại → bỏ qua](/images/diagrams/combo-idempotent.svg "Consumer idempotent với marker Redis")

## Case C01 — cộng số dư đúng một lần

Producer gửi **cùng một sự kiện** (cùng `eventId`) 3 lần để giả lập giao lặp:

```java
var event = new DomainEvent(UUID.randomUUID().toString(), account, amount, Instant.now());
for (int i = 0; i < times; i++) kafka.send(IDEMPOTENT, event.eventId(), event);
```

Consumer dùng **marker** `lab:idem:processed:{eventId}`:

```java
@KafkaListener(id = "c01-idempotent", topics = IDEMPOTENT, groupId = "lab-idempotent")
public void onEvent(DomainEvent event) {
    String marker = "lab:idem:processed:" + event.eventId();
    Boolean first = redis.opsForValue().setIfAbsent(marker, "processing", Duration.ofDays(1));  // SET NX EX
    if (!Boolean.TRUE.equals(first)) {
        log.add("combo.c01", "BỎ QUA bản trùng của %s", event.eventId());
        return;
    }
    try {
        Long balance = redis.opsForHash().increment(BALANCES, event.account(), event.amount());  // HINCRBY
        redis.opsForValue().set(marker, "done", Duration.ofDays(1));
    } catch (RuntimeException e) {
        redis.delete(marker);            // lỗi → gỡ marker để lần giao sau được xử lý lại
        throw e;
    }
}
```

```bash
curl -X POST 'localhost:8080/api/combo/c01/events?account=acc-1&amount=100&times=3'
sleep 2
curl localhost:8080/api/combo/c01/balances
curl 'localhost:8080/api/logs?channel=combo.c01'
```

![Kết quả C01: gửi 3 lần cùng eventId; lần 1 acc-1 += 100 → 100; hai lần sau BỎ QUA bản trùng; balances acc-1 = 100](/images/results/C01.png "C01 — 3 bản giao, số dư chỉ cộng một lần")

- 3 bản ghi cùng `eventId` tới consumer.
- Bản đầu: `SET NX` thành công → `acc-1 += 100 → 100`, marker chuyển sang `done`.
- Hai bản sau: `SET NX` thất bại → **BỎ QUA bản trùng**.
- `GET /balances` → `{"acc-1": "100"}`, không phải 300.

Trên RedisInsight, Hash số dư chỉ có `acc-1 = 100`; còn Kafka UI cho thấy topic thật sự chứa 3 bản ghi giống hệt nhau:

![RedisInsight: Hash lab:idem:balances với acc-1 = 100](/images/ui/ri-idem-balances.png "lab:idem:balances — số dư sau 3 lần giao")

![Kafka UI: topic lab.idempotent có 3 bản ghi cùng key eventId](/images/ui/ku-idempotent.png "lab.idempotent — ba bản ghi giống hệt nhau")

## Những điểm tinh tế

1. **Key của bản ghi = eventId** → mọi bản trùng vào cùng partition, được xử lý **tuần tự** bởi một consumer. Nhờ đó trạng thái `processing` gần như không bị tranh chấp.
2. **Marker và tác động không nguyên tử với nhau**: nếu consumer chết **sau** `HINCRBY` nhưng **trước** khi ghi `done`, marker `processing` vẫn còn → bản giao lại bị bỏ qua (đúng, vì đã cộng). Nếu chết **trước** `HINCRBY` → marker kẹt `processing` cho tới hết TTL, sự kiện bị bỏ qua sai. Khi cần chặt chẽ tuyệt đối, gộp kiểm tra + tác động vào **một Lua script**, hoặc lưu marker **cùng transaction** với dữ liệu nghiệp vụ trong DB (bảng `processed_events` có unique key).
3. **TTL của marker** phải dài hơn khoảng thời gian một bản trùng có thể xuất hiện (retention của topic, thời gian replay). Lab dùng 1 ngày.
4. Ưu tiên **thao tác tự nhiên idempotent** khi có thể: `SET status=PAID` idempotent, còn `INCRBY` thì không.

## Bài tập

1. Viết Lua script gộp "SET NX marker + HINCRBY" thành một bước, thay cho đoạn Java.
2. Gửi 10 sự kiện khác nhau, mỗi sự kiện 3 lần, cho 3 tài khoản. Kiểm tra tổng số dư.
3. Mô phỏng lỗi: ném exception khi `amount == 13`. Quan sát log K08-style retry và marker có bị kẹt không.

```quiz
[
  {"q": "Vì sao consumer Kafka nên idempotent?", "options": ["Vì Kafka chậm", "Vì at-least-once và replay có thể giao một bản ghi nhiều lần", "Vì Redis yêu cầu", "Vì DLT"], "answer": 1, "explain": "Bản trùng là bình thường trong hệ phân tán."},
  {"q": "Marker trong C01 dùng lệnh Redis nào để phát hiện bản trùng?", "options": ["GET", "SET NX EX", "INCR", "PUBLISH"], "answer": 1, "explain": "Chỉ lần đầu SET NX thành công."},
  {"q": "Vì sao xoá marker khi xử lý lỗi?", "options": ["Để tiết kiệm RAM", "Để lần giao sau được xử lý lại thay vì bị bỏ qua", "Để Kafka commit offset", "Không cần thiết"], "answer": 1, "explain": "Nếu không, sự kiện chưa xử lý xong sẽ bị coi là trùng."},
  {"q": "Thao tác nào tự nhiên idempotent?", "options": ["INCRBY balance 100", "SET order:1:status PAID", "RPUSH log x", "ZINCRBY lb 10 an"], "answer": 1, "explain": "Ghi cùng giá trị nhiều lần cho cùng kết quả."}
]
```
