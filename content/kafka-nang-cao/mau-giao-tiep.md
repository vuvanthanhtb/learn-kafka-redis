---
objectives:
  - Dựng request/reply đồng bộ trên nền Kafka bằng ReplyingKafkaTemplate và @SendTo (case K11)
  - Lọc bản ghi ở tầng container bằng RecordFilterStrategy (case K12)
  - Gửi nhiều kiểu message trên một topic và định tuyến theo kiểu bằng @KafkaHandler (case K13)
---

## Request/Reply — K11

Kafka vốn là bất đồng bộ, nhưng đôi khi bạn cần "hỏi và chờ trả lời" mà vẫn muốn đi qua Kafka (tận dụng hạ tầng sẵn có, audit, tách service). `ReplyingKafkaTemplate` làm việc này:

![Client gửi request kèm header REPLY_TOPIC và CORRELATION_ID; server @SendTo trả về reply topic; template ghép reply theo correlation id](/images/diagrams/kafka-request-reply.svg "Request/Reply trên Kafka")

```java
// Client
var request = new ProducerRecord<String, Object>(RPC_REQUEST, symbol, new QuoteRequest(symbol, quantity));
var reply = replying.sendAndReceive(request).get(10, TimeUnit.SECONDS);

// Server
@KafkaListener(id = "k11-rpc-server", topics = RPC_REQUEST, groupId = "lab-rpc-server")
@SendTo                                     // không ghi topic → dùng header REPLY_TOPIC do client gửi kèm
public QuoteReply handle(QuoteRequest request) { ... return new QuoteReply(...); }
```

- Template tự thêm header `kafka_replyTopic = lab.rpc.reply` và `kafka_correlationId` (ngẫu nhiên).
- Server trả về object → Spring gửi vào reply topic, **sao chép correlation id**.
- Template có một listener container riêng (group `lab-rpc-client`) đọc `lab.rpc.reply`, ghép reply với `CompletableFuture` đang chờ theo correlation id.

```bash
curl 'localhost:8080/api/kafka/k11/quote?symbol=FPT&quantity=10'
curl 'localhost:8080/api/kafka/k11/quote?symbol=VNM&quantity=100'
```

![Kết quả K11: FPT x10 = 7983.40 round trip 23ms; VNM x100 = 95141.00 round trip 12ms; servedBy kafka-2](/images/results/K11.png "K11 — hai yêu cầu báo giá qua Kafka")

- Round trip **23 ms** và **12 ms**: đi qua 2 topic và 2 lần poll, chậm hơn gọi HTTP trực tiếp nhưng vẫn nhỏ.
- `servedBy = kafka-2`: luồng consumer phía server xử lý yêu cầu.

![Kafka UI: bản ghi reply VNM trong lab.rpc.reply với header kafka_correlationId và __TypeId__ QuoteReply](/images/ui/ku-rpc-reply.png "lab.rpc.reply — reply mang correlation id")

> Khi có nhiều instance client, mỗi instance phải nhận được **reply của chính nó**: hoặc mỗi instance một reply topic, hoặc dùng chung topic nhiều partition và gắn header `REPLY_PARTITION` cố định cho từng instance. Và đừng lạm dụng: request/reply làm mất tính tách rời theo thời gian vốn là thế mạnh của Kafka.

## Lọc bản ghi — K12

Consumer chỉ quan tâm một phần dữ liệu trên topic. Thay vì `if (...) return;` trong mọi listener, khai báo một `RecordFilterStrategy` — trả **true** nghĩa là **bỏ** bản ghi:

```java
@Bean
RecordFilterStrategy<Object, Object> lowPriorityFilter() {
    return rec -> rec.value() instanceof OrderEvent o && o.priority() == OrderEvent.Priority.LOW;
}

@KafkaListener(id = "k12-filter", topics = FILTER, groupId = "lab-filter", filter = "lowPriorityFilter")
public void onOrder(OrderEvent order) { ... }
```

```bash
curl -X POST localhost:8080/api/kafka/k12/filter         # gửi F0..F8, priority = LOW, NORMAL, HIGH lặp lại
curl 'localhost:8080/api/logs?channel=kafka.k12'
```

![Kết quả K12: listener nhận F1 NORMAL, F2 HIGH, F4, F5, F7, F8; F0, F3, F6 LOW bị lọc](/images/results/K12.png "K12 — 9 đơn gửi, 6 đơn tới listener")

- 9 đơn gửi đi, listener nhận **6** (`F1, F2, F4, F5, F7, F8`); `F0, F3, F6` (LOW) bị lọc.
- Bản ghi bị lọc vẫn được **commit offset** (mặc định) — chúng không bị đọc lại.
- Lọc vẫn phải tải bản ghi về và deserialize. Nếu phần lớn dữ liệu bị bỏ, nên tách topic theo loại ngay từ producer.

![Kafka UI: topic lab.filter chứa đủ 9 đơn F0..F8 ở offset 0..8](/images/ui/ku-filter.png "lab.filter — topic vẫn chứa đủ 9 đơn")

## Nhiều kiểu message trên một topic — K13

Đặt các sự kiện liên quan (cùng thực thể, cần thứ tự) chung một topic là thiết kế phổ biến. JSON serializer của Spring thêm header `__TypeId__` = tên class; phía nhận dùng `@KafkaListener` **ở mức class** và các `@KafkaHandler` chọn theo kiểu:

```java
public sealed interface Notification permits Notification.Email, Notification.Sms, Notification.Push {
    record Email(String to, String subject) implements Notification {}
    record Sms(String phone, String text) implements Notification {}
    record Push(String deviceId, String title) implements Notification {}
}

@Component
@KafkaListener(id = "k13-notifications", topics = NOTIFICATIONS, groupId = "lab-notifications")
public class K13MultiTypeCase {
    @KafkaHandler public void email(Notification.Email email) { ... }
    @KafkaHandler public void sms(Notification.Sms sms) { ... }
    @KafkaHandler(isDefault = true) public void other(Object payload) { ... }
}
```

```bash
curl -X POST localhost:8080/api/kafka/k13/notifications
curl 'localhost:8080/api/logs?channel=kafka.k13'
```

![Kết quả K13: Email → handler email, Sms → handler sms, Push → handler mặc định](/images/results/K13.png "K13 — định tuyến theo kiểu payload")

- `Email` và `Sms` tới handler riêng; `Push` không có handler riêng nên rơi vào **handler mặc định**.
- Kiểu được chọn nhờ header `__TypeId__` — xem trên Kafka UI:

![Kafka UI: header __TypeId__ của bản ghi lab.notifications là com.lab.kafkaredis.kafka.model.Notification$Push](/images/ui/ku-notifications-headers.png "Header __TypeId__ quyết định handler")

> `__TypeId__` gắn chặt consumer với **tên class Java** của producer. Giữa các team/ngôn ngữ, nên dùng header kiểu logic (`event-type: email.requested`) kèm `spring.json.type.mapping`, hoặc schema registry (Avro/Protobuf).

## Bài tập

1. Tắt server K11 (`POST /api/kafka/containers/k11-rpc-server/stop`) rồi gọi quote. Lỗi gì sau bao lâu? Bật lại.
2. Đổi filter K12 để chỉ nhận đơn `HIGH`. Thêm `ackDiscarded` có ý nghĩa gì?
3. Thêm kiểu `Notification.Webhook` nhưng **không** thêm handler. Điều gì xảy ra? Nếu bỏ handler mặc định thì sao?

```quiz
[
  {"q": "ReplyingKafkaTemplate ghép reply với request bằng gì?", "options": ["Offset", "Header correlation id", "Key của bản ghi", "Timestamp"], "answer": 1, "explain": "Server sao chép correlation id vào reply."},
  {"q": "RecordFilterStrategy trả về true nghĩa là?", "options": ["Giữ bản ghi", "Bỏ bản ghi (không gọi listener)", "Gửi vào DLT", "Retry"], "answer": 1, "explain": "true = discard."},
  {"q": "@KafkaHandler chọn phương thức dựa vào?", "options": ["Partition", "Kiểu payload sau khi deserialize (từ header __TypeId__)", "Key", "Tên topic"], "answer": 1, "explain": "Kiểu Java của payload quyết định handler."},
  {"q": "Nhược điểm của header __TypeId__ khi tích hợp nhiều team?", "options": ["Tốn băng thông lớn", "Gắn chặt với tên class Java của producer", "Không hỗ trợ JSON", "Làm mất thứ tự"], "answer": 1, "explain": "Dùng type mapping hoặc schema registry để tách rời."}
]
```
