---
objectives:
  - Hiểu offset được commit khi nào và quan hệ giữa thời điểm commit với at-most-once / at-least-once
  - Tự commit bằng Acknowledgment.acknowledge() và trả message về bằng nack() (case K07)
  - Đọc lại dữ liệu cũ bằng seek: về đầu, về offset, về timestamp (case K14)
---

## Offset đã commit = "đã xử lý tới đây"

Consumer group lưu một con số cho mỗi partition: **offset của bản ghi tiếp theo cần đọc**. Khi consumer khởi động lại (hoặc partition chuyển sang consumer khác sau rebalance), việc đọc tiếp tục từ offset đã commit.

Thứ tự giữa *xử lý* và *commit* quyết định ngữ nghĩa giao nhận:

| Thứ tự | Nếu crash ở giữa | Ngữ nghĩa |
|---|---|---|
| Commit **trước**, xử lý sau | Bản ghi bị bỏ qua | at-most-once (có thể mất) |
| Xử lý **trước**, commit sau | Bản ghi được xử lý lại | **at-least-once** (có thể trùng) |
| Xử lý + commit trong **một transaction** | Không mất, không trùng (trong Kafka) | exactly-once (bài Transaction) |

Spring Kafka mặc định dùng `AckMode.BATCH`: commit sau khi listener xử lý xong cả lô bản ghi của một lần `poll()` → at-least-once. Vì "có thể trùng" là mặc định, **consumer nên idempotent** (bài C01).

## Case K07 — commit thủ công và nack

Factory riêng với `AckMode.MANUAL_IMMEDIATE`: chỉ commit khi code gọi `acknowledge()`, và commit **ngay** (không gom).

```java
@Bean
ConcurrentKafkaListenerContainerFactory<Object, Object> manualAckFactory(...) {
    var factory = newFactory(configurer, consumerFactory);
    factory.getContainerProperties().setAckMode(AckMode.MANUAL_IMMEDIATE);
    return factory;
}

@KafkaListener(id = "k07-manual-ack", topics = MANUAL_ACK, groupId = "lab-manual-ack",
        containerFactory = "manualAckFactory")
public void onMessage(ConsumerRecord<String, Object> rec, Acknowledgment ack) {
    String value = String.valueOf(rec.value());
    if (value.contains("nack") && nacked.add(rec.offset())) {
        ack.nack(Duration.ofSeconds(1));          // không commit, seek lại, giao lại sau 1s
        return;
    }
    ack.acknowledge();                            // commit offset = rec.offset() + 1
}
```

```bash
curl -X POST 'localhost:8080/api/kafka/k07/manual-ack?message=đơn bình thường'
curl -X POST 'localhost:8080/api/kafka/k07/manual-ack?message=hãy nack tôi'
sleep 6
curl 'localhost:8080/api/logs?channel=kafka.k07'
```

![Kết quả K07: offset bình thường ACK và commit offset+1; offset có chữ nack bị NACK rồi được giao lại và ACK](/images/results/K07.png "K07 — ACK, NACK rồi giao lại")

Đọc log:

1. Bản ghi bình thường → `ACK (commit offset N+1)`: offset commit luôn là **vị trí kế tiếp**, không phải offset vừa xử lý.
2. Bản ghi chứa "nack" → `NACK ... giao lại sau 1s`. `nack()` **seek** consumer về đúng offset đó và tạm dừng; các bản ghi phía sau trong partition cũng phải chờ.
3. Vài giây sau, cùng offset được giao lại → lần này xử lý xong và `ACK`. Lab dùng tập `nacked` để chỉ nack một lần cho mỗi offset — nếu không, bản ghi sẽ bị nack mãi mãi.

> `nack` hữu ích khi lỗi là tạm thời (DB đang bận). Với lỗi lặp lại, hãy dùng error handler có giới hạn số lần + DLT (bài tiếp theo) để không chặn partition vô hạn.

## Case K14 — replay bằng seek

Vì Kafka giữ dữ liệu sau khi đọc, consumer có thể **tua lại**: sửa bug rồi xử lý lại, dựng lại cache/projection, hay debug. Lab kế thừa `AbstractConsumerSeekAware` để có các hàm `seekToBeginning()`, `seekToEnd()`, `seekToTimestamp()` và callback `seek(topic, partition, offset)`.

```java
public Map<String, Object> replay(String from, Long value) {
    switch (from) {
        case "beginning" -> seekToBeginning();
        case "end" -> seekToEnd();
        case "timestamp" -> seekToTimestamp(require(value));
        default -> getSeekCallbacks().forEach((tp, cb) -> cb.seek(tp.topic(), tp.partition(), require(value)));
    }
    ...
}
```

```bash
curl -X POST 'localhost:8080/api/kafka/k14/send?count=5'
curl -X POST 'localhost:8080/api/kafka/k14/replay?from=offset&value=2'
sleep 6
curl -X POST 'localhost:8080/api/kafka/k14/replay?from=beginning'
sleep 6
curl 'localhost:8080/api/logs?channel=kafka.k14'
```

![Kết quả K14: đọc offset 5..9; seek về offset 2 đọc lại 2..9; seek về đầu đọc lại từ 0](/images/results/K14.png "K14 — đọc mới, replay từ offset 2, replay từ đầu")

- Lần gửi đầu, topic đã có sẵn 5 bản ghi từ lần thử trước nên các event mới nằm ở **offset 5 → 9**.
- `seek offset=2` → consumer đọc lại **2, 3, 4, 5…9**: cả bản cũ lẫn bản mới.
- `seek beginning` → đọc lại từ **offset 0**.
- Seek được áp dụng ở **lần `poll()` kế tiếp** trên luồng consumer, nên có độ trễ vài giây. Seek không đổi offset đã commit cho tới khi bản ghi được xử lý và commit lại.

Kafka UI cho thấy group `lab-replay` có *current offset* = *end offset* sau khi replay xong:

![Kafka UI: Messages của topic lab.replay](/images/ui/ku-replay.png "lab.replay — các event có thể đọc lại bất cứ lúc nào")

Ngoài code, có thể **reset offset của cả group** bằng CLI khi group đang dừng:

```bash
docker exec lab-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group lab-replay --topic lab.replay --reset-offsets --to-earliest --execute
```

## Bài tập

1. Đổi `AckMode` của K07 thành `MANUAL` (không `_IMMEDIATE`). Khác biệt về thời điểm commit là gì?
2. Gọi K14 với `from=timestamp&value=<epoch ms của 1 phút trước>`. Consumer đọc lại từ đâu?
3. Kịch bản: service tính điểm thưởng bị bug trong 2 giờ. Dùng replay để sửa thế nào mà không cộng điểm hai lần? (Gợi ý: kết hợp idempotency.)

```quiz
[
  {"q": "Xử lý xong rồi mới commit offset cho ngữ nghĩa nào?", "options": ["at-most-once", "at-least-once", "exactly-once", "không đảm bảo gì"], "answer": 1, "explain": "Crash sau xử lý, trước commit → bản ghi được giao lại → có thể trùng."},
  {"q": "Sau khi ACK bản ghi offset 7, offset được commit là?", "options": ["6", "7", "8", "0"], "answer": 2, "explain": "Offset commit là vị trí bản ghi kế tiếp cần đọc."},
  {"q": "ack.nack(Duration.ofSeconds(1)) làm gì?", "options": ["Xoá bản ghi", "Gửi bản ghi vào DLT", "Không commit, seek về bản ghi này và giao lại sau 1 giây", "Commit và bỏ qua"], "answer": 2, "explain": "Các bản ghi sau trong partition cũng chờ."},
  {"q": "Vì sao Kafka cho phép replay còn hàng đợi truyền thống thường không?", "options": ["Kafka nhanh hơn", "Kafka giữ dữ liệu theo retention, đọc không xoá; consumer tự quản lý offset", "Kafka có transaction", "Kafka dùng ZooKeeper"], "answer": 1, "explain": "Log bền vững là nền tảng của replay."}
]
```
