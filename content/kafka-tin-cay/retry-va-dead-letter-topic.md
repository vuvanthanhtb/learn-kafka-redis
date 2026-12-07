---
objectives:
  - Hiểu vì sao một bản ghi lỗi có thể chặn cả partition và cần giới hạn số lần thử
  - Cấu hình DefaultErrorHandler với FixedBackOff, ngoại lệ không retry và DeadLetterPublishingRecoverer (case K08)
  - Xử lý poison pill (bản ghi không deserialize được) bằng ErrorHandlingDeserializer
  - Đọc header ngoại lệ trong bản ghi DLT để điều tra
---

## Bài toán

Listener ném exception → Spring Kafka mặc định **seek lại** bản ghi đó và thử tiếp. Nếu lỗi là vĩnh viễn (dữ liệu sai, bug), consumer sẽ thử mãi, **cả partition đứng yên** phía sau nó. Cần:

1. **Retry có giới hạn** cho lỗi tạm thời (timeout DB, mạng).
2. **Không retry** lỗi vĩnh viễn (dữ liệu không hợp lệ).
3. Hết lượt → đẩy bản ghi sang **Dead Letter Topic (DLT)** kèm thông tin lỗi, rồi đi tiếp.

![Luồng retry chặn: lần 1, lần 2, lần 3 trên cùng consumer; hết lượt → DeadLetterPublishingRecoverer → lab.retry.DLT](/images/diagrams/kafka-retry-dlt.svg "Retry chặn + Dead Letter Topic")

## Cấu hình trong lab

```java
@Bean
CommonErrorHandler labErrorHandler(KafkaTemplate<String, Object> kafkaTemplate, ProducerFactory<String, Object> pf) {
    // bản ghi hỏng có value là byte[] gốc → gửi nguyên byte, không bọc JSON
    Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>();
    templates.put(byte[].class, new KafkaTemplate<>(pf,
            Map.of(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class)));
    templates.put(Object.class, kafkaTemplate);
    var recoverer = new DeadLetterPublishingRecoverer(templates,
            (rec, ex) -> new TopicPartition(rec.topic() + ".DLT", -1));
    var handler = new DefaultErrorHandler(recoverer, new FixedBackOff(500L, 2L)); // 1 lần + 2 retry, cách 500ms
    handler.addNotRetryableExceptions(IllegalArgumentException.class, DeserializationException.class);
    return handler;
}
```

- `FixedBackOff(500, 2)` → tổng **3 lần** xử lý, cách nhau 500 ms.
- `addNotRetryableExceptions` → `IllegalArgumentException` và `DeserializationException` vào DLT **ngay lần đầu**.
- Spring Boot tự gắn `CommonErrorHandler` bean này vào factory mặc định.
- Consumer dùng `ErrorHandlingDeserializer` bọc `JacksonJsonDeserializer` (trong `application.yml`): khi JSON hỏng, thay vì exception trong `poll()` (vòng lặp vô tận), bản ghi được chuyển cho error handler với `DeserializationException`.

Listener mô phỏng 4 loại message:

```java
@KafkaListener(id = "k08-retry", topics = RETRY, groupId = "lab-retry")
public void onMessage(String message, @Header(KafkaHeaders.OFFSET) long offset) {
    int attempt = attempts.merge(offset, 1, Integer::sum);
    if (message.startsWith("invalid")) throw new IllegalArgumentException("dữ liệu không hợp lệ, retry vô ích");
    if (message.startsWith("fail") || (message.startsWith("flaky") && attempt < 2))
        throw new IllegalStateException("lỗi tạm thời ở lần " + attempt);
    log.add("kafka.k08", "offset %d xử lý THÀNH CÔNG sau %d lần", offset, attempt);
}
```

## Chạy lab

```bash
for m in ok-1 flaky-1 fail-1 invalid-1; do
  curl -s -X POST "localhost:8080/api/kafka/k08/retry?message=$m"; echo
done
curl -X POST localhost:8080/api/kafka/k08/poison-pill      # gửi chuỗi '{this is not json'
sleep 4
curl 'localhost:8080/api/logs?channel=kafka.k08'
```

![Kết quả K08: ok-1 thành công lần 1; flaky-1 thành công lần 2; fail-1 ba lần rồi DLT IllegalStateException; invalid-1 DLT ngay IllegalArgumentException; poison pill DLT DeserializationException](/images/results/K08.png "K08 — bốn loại message và đích đến của chúng")

| Message | Số lần thử | Kết cục | Exception trong header DLT |
|---|---|---|---|
| `ok-1` | 1 | Thành công | — |
| `flaky-1` | 2 | Thành công ở lần 2 | — |
| `fail-1` | **3** (1 + 2 retry) | DLT | `IllegalStateException: lỗi tạm thời ở lần 3` |
| `invalid-1` | **1** | DLT ngay | `IllegalArgumentException` (không retry) |
| poison pill | 0 (không tới listener) | DLT ngay | `DeserializationException: failed to deserialize` |

Chú ý: trong lúc `fail-1` đang retry (≈ 1 giây), `invalid-1` ở offset sau **phải chờ** — đây là bản chất "chặn" của kiểu retry này.

## Bản ghi trong DLT

`DeadLetterPublishingRecoverer` giữ nguyên key/value và thêm header `kafka_dlt-original-topic`, `-original-partition`, `-original-offset`, `-exception-fqcn`, `-exception-message`, `-exception-stacktrace`… Đủ để biết bản ghi đến từ đâu và vì sao hỏng.

![Kafka UI: danh sách bản ghi trong lab.retry.DLT](/images/ui/ku-retry-dlt-list.png "lab.retry.DLT — ba bản ghi lỗi")

![Kafka UI: header của một bản ghi DLT với original-topic, original-offset, exception-fqcn, exception-message](/images/ui/ku-retry-dlt.png "Header DLT cho biết nguồn gốc và nguyên nhân lỗi")

## Làm gì với DLT?

- **Cảnh báo**: số bản ghi trong DLT > 0 là tín hiệu cần người xem.
- **Sửa & phát lại**: sau khi sửa bug/dữ liệu, đọc DLT và gửi lại topic gốc (công cụ nội bộ, hoặc Kafka UI *Produce Message*).
- **Không** để DLT tích tụ vô hạn mà không ai đọc.

## Bài tập

1. Đổi backoff thành `ExponentialBackOffWithMaxRetries(4)` với initial 200 ms, multiplier 2. Chạy lại `fail-1` và đo tổng thời gian tới khi vào DLT.
2. Thêm `NullPointerException` vào danh sách không retry. Lý do nên/không nên?
3. Viết một endpoint "replay DLT": đọc toàn bộ `lab.retry.DLT` và gửi lại `lab.retry`.

```quiz
[
  {"q": "Với FixedBackOff(500, 2), bản ghi fail-1 được xử lý tổng cộng mấy lần?", "options": ["1", "2", "3", "500"], "answer": 2, "explain": "1 lần đầu + 2 lần retry."},
  {"q": "Vì sao invalid-1 vào DLT ngay mà không retry?", "options": ["Vì là bản ghi cuối", "IllegalArgumentException nằm trong danh sách not-retryable", "Do lỗi mạng", "Do consumer bị pause"], "answer": 1, "explain": "Lỗi dữ liệu vĩnh viễn, retry vô ích."},
  {"q": "Poison pill là gì?", "options": ["Bản ghi quá lớn", "Bản ghi không deserialize được, nếu không xử lý sẽ làm consumer lỗi lặp vô hạn", "Bản ghi trùng key", "Bản ghi đã hết retention"], "answer": 1, "explain": "ErrorHandlingDeserializer biến nó thành lỗi có thể đưa vào DLT."},
  {"q": "Nhược điểm chính của retry chặn (blocking)?", "options": ["Mất dữ liệu", "Bản ghi phía sau trong partition phải chờ trong lúc retry", "Không giữ thứ tự", "Không ghi được DLT"], "answer": 1, "explain": "Giải pháp: retry topic không chặn (bài tiếp)."}
]
```
