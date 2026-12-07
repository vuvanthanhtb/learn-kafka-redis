---
objectives:
  - Understand why one failing record can block a whole partition and why retries need a limit
  - Configure DefaultErrorHandler with FixedBackOff, non-retryable exceptions and DeadLetterPublishingRecoverer (case K08)
  - Handle a poison pill (a record that cannot be deserialized) with ErrorHandlingDeserializer
  - Read the exception headers on a DLT record to investigate
---

## The problem

When a listener throws, Spring Kafka by default **seeks back** to that record and tries again. If the error is permanent (bad data, a bug), the consumer retries forever and **the whole partition stalls** behind it. We need:

1. **Bounded retries** for transient errors (DB timeout, network).
2. **No retries** for permanent errors (invalid data).
3. When attempts run out → publish the record to a **Dead Letter Topic (DLT)** with error details, then move on.

![Blocking retry: attempts 1, 2, 3 on the same consumer; when exhausted → DeadLetterPublishingRecoverer → lab.retry.DLT](/images/diagrams/kafka-retry-dlt.svg "Blocking retry + Dead Letter Topic")

## Lab configuration

```java
@Bean
CommonErrorHandler labErrorHandler(KafkaTemplate<String, Object> kafkaTemplate, ProducerFactory<String, Object> pf) {
    // a broken record's value is the original byte[] → publish raw bytes, do not wrap in JSON
    Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>();
    templates.put(byte[].class, new KafkaTemplate<>(pf,
            Map.of(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class)));
    templates.put(Object.class, kafkaTemplate);
    var recoverer = new DeadLetterPublishingRecoverer(templates,
            (rec, ex) -> new TopicPartition(rec.topic() + ".DLT", -1));
    var handler = new DefaultErrorHandler(recoverer, new FixedBackOff(500L, 2L)); // 1 attempt + 2 retries, 500ms apart
    handler.addNotRetryableExceptions(IllegalArgumentException.class, DeserializationException.class);
    return handler;
}
```

- `FixedBackOff(500, 2)` → **3 attempts** in total, 500 ms apart.
- `addNotRetryableExceptions` → `IllegalArgumentException` and `DeserializationException` go to the DLT **on the first attempt**.
- Spring Boot automatically wires this `CommonErrorHandler` bean into the default factory.
- The consumer uses `ErrorHandlingDeserializer` wrapping `JacksonJsonDeserializer` (in `application.yml`): when JSON is broken, instead of an exception inside `poll()` (an endless loop), the record is handed to the error handler with a `DeserializationException`.

The listener simulates 4 kinds of message:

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

(The exception messages mean "invalid data, retrying is pointless" and "transient error on attempt N".)

## Run the lab

```bash
for m in ok-1 flaky-1 fail-1 invalid-1; do
  curl -s -X POST "localhost:8080/api/kafka/k08/retry?message=$m"; echo
done
curl -X POST localhost:8080/api/kafka/k08/poison-pill      # sends the string '{this is not json'
sleep 4
curl 'localhost:8080/api/logs?channel=kafka.k08'
```

![K08 result: ok-1 succeeds on attempt 1; flaky-1 on attempt 2; fail-1 three attempts then DLT IllegalStateException; invalid-1 straight to DLT IllegalArgumentException; poison pill to DLT DeserializationException](/images/results/K08.png "K08 — four kinds of message and where they end up")

In the log, `lần N` = "attempt N", `xử lý THÀNH CÔNG sau N lần` = "processed successfully after N attempts", `DLT nhận` = "DLT received".

| Message | Attempts | Outcome | Exception in DLT headers |
|---|---|---|---|
| `ok-1` | 1 | Success | — |
| `flaky-1` | 2 | Success on attempt 2 | — |
| `fail-1` | **3** (1 + 2 retries) | DLT | `IllegalStateException` |
| `invalid-1` | **1** | DLT immediately | `IllegalArgumentException` (not retryable) |
| poison pill | 0 (never reaches the listener) | DLT immediately | `DeserializationException: failed to deserialize` |

Note: while `fail-1` is retrying (≈ 1 second), `invalid-1` at the next offset **has to wait** — that is what "blocking" means here.

## Records in the DLT

`DeadLetterPublishingRecoverer` keeps the original key/value and adds headers `kafka_dlt-original-topic`, `-original-partition`, `-original-offset`, `-exception-fqcn`, `-exception-message`, `-exception-stacktrace`… Enough to know where a record came from and why it failed.

![Kafka UI: records in lab.retry.DLT](/images/ui/ku-retry-dlt-list.png "lab.retry.DLT — three failed records")

![Kafka UI: headers of a DLT record with original-topic, original-offset, exception-fqcn, exception-message](/images/ui/ku-retry-dlt.png "DLT headers tell you the origin and the cause")

## What to do with a DLT?

- **Alert**: DLT count > 0 means someone needs to look.
- **Fix & replay**: after fixing the bug/data, read the DLT and send records back to the source topic (an internal tool, or Kafka UI *Produce Message*).
- **Don't** let a DLT grow forever with nobody reading it.

## Exercises

1. Change the backoff to `ExponentialBackOffWithMaxRetries(4)` with initial 200 ms, multiplier 2. Rerun `fail-1` and measure the total time until it reaches the DLT.
2. Add `NullPointerException` to the non-retryable list. Arguments for and against?
3. Write a "replay DLT" endpoint: read all of `lab.retry.DLT` and send it back to `lab.retry`.

```quiz
[
  {"q": "With FixedBackOff(500, 2), how many times is fail-1 processed in total?", "options": ["1", "2", "3", "500"], "answer": 2, "explain": "1 initial attempt + 2 retries."},
  {"q": "Why does invalid-1 go to the DLT without retries?", "options": ["It is the last record", "IllegalArgumentException is in the not-retryable list", "Network error", "The consumer is paused"], "answer": 1, "explain": "Permanent data errors make retries pointless."},
  {"q": "What is a poison pill?", "options": ["An oversized record", "A record that cannot be deserialized and would otherwise make the consumer fail endlessly", "A duplicate-key record", "An expired record"], "answer": 1, "explain": "ErrorHandlingDeserializer turns it into an error that can go to the DLT."},
  {"q": "The main drawback of blocking retry?", "options": ["Data loss", "Later records in the partition wait during retries", "No ordering", "Cannot write a DLT"], "answer": 1, "explain": "The fix: non-blocking retry topics (next lesson)."}
]
```
