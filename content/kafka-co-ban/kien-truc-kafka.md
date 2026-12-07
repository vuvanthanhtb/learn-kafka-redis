---
objectives:
  - Giải thích được broker, topic, partition, offset, producer, consumer và consumer group
  - Hiểu vì sao Kafka là "log" chứ không phải hàng đợi xoá-sau-khi-đọc
  - Gửi và nhận message đầu tiên với KafkaTemplate và @KafkaListener (case K01)
  - Đọc được metadata trả về (topic, partition, offset, timestamp) và đối chiếu trên Kafka UI
---

## Kafka là một commit log phân tán

Hãy hình dung Kafka như một **cuốn sổ chỉ được viết thêm**. Producer viết thêm dòng mới vào cuối sổ; consumer đọc từ một vị trí nào đó và **tự nhớ mình đã đọc tới đâu**. Đọc xong, dữ liệu **không bị xoá** — nó ở đó cho tới khi hết thời gian lưu (`retention.ms`, mặc định 7 ngày) hoặc bị nén (compaction).

![Producer gửi vào topic 3 partition; mỗi partition là dãy offset tăng dần; consumer group chia nhau partition](/images/diagrams/kafka-anatomy.svg "Giải phẫu Kafka: topic → partition → offset → consumer group")

| Khái niệm | Ý nghĩa |
|---|---|
| **Broker** | Một server Kafka. Lab có 1 broker (KRaft, vừa là controller). |
| **Topic** | Tên một luồng sự kiện, vd. `lab.orders`. |
| **Partition** | Topic được chia thành nhiều partition — đơn vị song song và đơn vị **đảm bảo thứ tự**. |
| **Offset** | Số thứ tự của bản ghi *trong một partition*, tăng dần từ 0, không bao giờ dùng lại. |
| **Producer** | Ghi bản ghi `(key, value, headers, timestamp)` vào topic. |
| **Consumer group** | Nhóm consumer cùng `group.id`; Kafka chia partition cho các thành viên và lưu **offset đã commit** của group trong topic nội bộ `__consumer_offsets`. |

Điểm khác biệt lớn nhất so với hàng đợi truyền thống (RabbitMQ, SQS): **nhiều group có thể đọc cùng một topic độc lập**, và một group có thể **tua lại** (replay) để đọc lại dữ liệu cũ.

## Case K01 — gửi/nhận cơ bản

Mã trong lab (`K01BasicCase.java`):

```java
public Map<String, Object> send(String message) throws Exception {
    // không có key → partitioner "sticky" chọn partition
    return KafkaSupport.meta(kafka.send(BASIC, message).get(10, TimeUnit.SECONDS));
}

@KafkaListener(id = "k01-basic", topics = BASIC, groupId = "lab-basic")
public void onMessage(String message,
                      @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                      @Header(KafkaHeaders.OFFSET) long offset) {
    log.add("kafka.k01", "nhận '%s' (partition=%d, offset=%d)", message, partition, offset);
}
```

- `kafka.send(topic, value)` trả về một `CompletableFuture<SendResult>`; `.get()` chờ broker xác nhận rồi lấy `RecordMetadata` (partition, offset, timestamp).
- Producer của lab cấu hình `acks=all` và `enable.idempotence=true` (xem `application.yml`): broker chỉ trả lời khi mọi replica trong ISR đã ghi, và retry của producer không tạo bản trùng.
- `@KafkaListener` tạo một *listener container*: một luồng nền liên tục `poll()` broker và gọi phương thức của bạn với từng bản ghi.

### Chạy lab

```bash
curl -X POST 'localhost:8080/api/kafka/k01/basic?message=xin chào Kafka'
curl -X POST 'localhost:8080/api/kafka/k01/basic?message=tin nhắn thứ hai'
curl -X POST 'localhost:8080/api/kafka/k01/basic?message=tin nhắn thứ ba'
curl 'localhost:8080/api/logs?channel=kafka.k01'
```

### Kết quả

![Kết quả K01: ba message cùng vào partition 2 với offset 0, 1, 2; consumer nhận đúng thứ tự](/images/results/K01.png "K01 — producer nhận metadata, consumer nhận đúng partition/offset")

Đọc kết quả:

1. Cả ba message đều vào **partition 2**, offset **0 → 1 → 2**. Không có key nên Kafka dùng **sticky partitioner**: gom các bản ghi liên tiếp vào cùng một partition cho tới khi batch đầy hoặc hết `linger.ms`, giúp batch to và ít request hơn. Bạn có thể thấy một partition khác — không sao.
2. `timestamp` là thời điểm producer tạo bản ghi (`CreateTime`), tính bằng epoch milli.
3. Consumer (luồng `kafka-5`) nhận đúng ba message, đúng thứ tự offset, chỉ vài ms sau khi gửi.

Trên Kafka UI, tab *Messages* của topic `lab.basic` cho thấy đúng các bản ghi đó với offset/partition tương ứng (ảnh dưới chụp sau khi chạy thêm K03 nên có cả các message `hello-*`).

![Kafka UI: tab Messages của lab.basic](/images/ui/ku-basic-messages.png "Kafka UI — các bản ghi trong lab.basic")

## Những điều cần nhớ

- **Thứ tự chỉ được đảm bảo trong một partition.** Muốn các sự kiện liên quan giữ thứ tự → cho chúng cùng key (bài tiếp theo).
- Offset là của **partition**, không phải của topic: `partition 0 offset 5` và `partition 2 offset 5` là hai bản ghi khác nhau.
- Consumer không "lấy đi" message: group `lab-basic` đọc xong thì group khác vẫn đọc lại được từ đầu.

## Bài tập

1. Gửi 20 message liên tục bằng vòng lặp `for i in $(seq 1 20); do curl -s -X POST "localhost:8080/api/kafka/k01/basic?message=m$i" >/dev/null; done`. Chúng rơi vào bao nhiêu partition? Vì sao?
2. Trên Kafka UI, mở *Consumers → lab-basic*: xem *current offset* và *end offset* từng partition.
3. Trong Kafka UI bấm **Produce Message** vào `lab.basic` với value tuỳ ý. Log `kafka.k01` có nhận không? Value có bị bọc dấu `"` không, vì sao? (Gợi ý: producer của app dùng JSON serializer.)

```quiz
[
  {"q": "Offset trong Kafka là gì?", "options": ["Số thứ tự bản ghi trong toàn topic", "Số thứ tự bản ghi trong một partition, tăng dần và không dùng lại", "Thời gian bản ghi được ghi", "Số lần consumer đọc bản ghi"], "answer": 1, "explain": "Mỗi partition có dãy offset riêng bắt đầu từ 0."},
  {"q": "Sau khi group lab-basic đọc xong message, chuyện gì xảy ra với message trên broker?", "options": ["Bị xoá ngay", "Vẫn được giữ tới khi hết retention hoặc bị compaction", "Chuyển sang topic DLT", "Bị đánh dấu đã đọc cho mọi group"], "answer": 1, "explain": "Kafka là log: đọc không xoá; mỗi group tự lưu offset của mình."},
  {"q": "Ba message không có key trong K01 đều vào cùng partition 2. Lý do?", "options": ["Topic chỉ có 1 partition", "Sticky partitioner gom bản ghi liên tiếp vào cùng partition để tạo batch lớn", "Kafka luôn ghi vào partition cuối", "Do consumer group chỉ có 1 consumer"], "answer": 1, "explain": "Từ Kafka 2.4, bản ghi không key dùng sticky partitioner thay cho round-robin từng bản ghi."},
  {"q": "acks=all nghĩa là gì?", "options": ["Producer không chờ xác nhận", "Leader ghi xong là trả lời", "Broker chỉ xác nhận khi mọi replica trong ISR đã ghi", "Consumer phải ack từng message"], "answer": 2, "explain": "acks=all (=-1) cho độ bền cao nhất; kết hợp min.insync.replicas trong cluster thật."}
]
```
