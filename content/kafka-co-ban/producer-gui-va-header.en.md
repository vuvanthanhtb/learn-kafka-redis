---
objectives:
  - Distinguish 4 send styles: synchronous, asynchronous with callback, fire-and-forget, explicit partition/timestamp
  - Understand the latency / throughput / error-visibility trade-offs of each (case K03)
  - Attach metadata with headers (trace-id, tenant) in two ways: ProducerRecord and MessageBuilder (case K04)
---

## What does the producer do when you call `send()`?

`KafkaTemplate.send()` does **not** hit the network immediately. The record goes through the serializer → partitioner → into a per-partition **batch** in a buffer; a background thread (`kafka-producer-network-thread`) ships the batch when it is full (`batch.size`) or `linger.ms` expires (the lab uses `5 ms`). That is why `send()` always returns a `CompletableFuture` — how you handle the future decides the send style.

## Case K03 — four send styles

```java
switch (mode) {
    case "sync" -> out.put("metadata",
            KafkaSupport.meta(kafka.send(BASIC, "sync", message).get(10, TimeUnit.SECONDS)));
    case "async" -> kafka.send(BASIC, "async", message).whenComplete((r, ex) -> {
            if (ex != null) log.add("kafka.k03", "gửi lỗi: %s", ex.getMessage());           // send failed
            else log.add("kafka.k03", "callback: đã ghi vào partition %d offset %d", ...);  // written to …
        });
    case "fire-and-forget" -> kafka.send(BASIC, message);
    case "partition" -> {
        var record = new ProducerRecord<String, Object>(BASIC, p, System.currentTimeMillis() - 60_000,
                "pinned", message);
        out.put("metadata", KafkaSupport.meta(kafka.send(record).get(10, TimeUnit.SECONDS)));
    }
}
```

```bash
for m in sync async fire-and-forget partition; do
  curl -s -X POST "localhost:8080/api/kafka/k03/send?mode=$m&message=hello-$m"; echo
done
curl 'localhost:8080/api/logs?channel=kafka.k0'      # prefix "kafka.k0" returns both k01 and k03
```

![K03 result: sync 7032µs, async 280µs, fire-and-forget 69µs, partition 4874µs; callback wrote partition 2 offset 4](/images/results/K03.png "K03 — how long each send style waits")

| Style | `elapsedMicros` | Do you see errors? | When to use |
|---|---|---|---|
| `sync` (`.get()`) | ~7,000 µs | Yes, immediately (exception) | Must be sure it is written before answering the user; low volume |
| `async` (callback) | ~280 µs | Yes, in the callback (producer thread) | The default for most cases: fast and still catches errors |
| `fire-and-forget` | ~69 µs | **No** | Logs, metrics that may lose a few records |
| `partition` + timestamp | ~4,900 µs | Yes | Write to a specific partition, or keep the original event timestamp |

More observations:

- The `sync` record has key `"sync"`, the `async` record key `"async"` → both landed in partition 2 in this run; the `partition` record is forced into **partition 0, offset 0** with a `timestamp` 60 seconds in the past.
- The `async` callback (`callback: đã ghi vào partition 2 offset 4` = "written to partition 2 offset 4") runs on `kafka-producer-network-thread` — **never do heavy work in the callback**, it blocks the producer's sending thread.
- The K01 consumer receives all 4 messages, including fire-and-forget, because the broker is healthy. The difference only shows up when something fails.

## Headers — metadata travelling with the message

Headers are a list of `key → byte[]` pairs carried with the record, **outside the payload**: ideal for trace ids, tenant, schema version, routing info…

```java
// option 1: ProducerRecord + byte[] headers
var record = new ProducerRecord<String, Object>(HEADERS, "k1", message);
record.headers().add("trace-id", traceId.getBytes(StandardCharsets.UTF_8));
record.headers().add("tenant", tenant.getBytes(StandardCharsets.UTF_8));
kafka.send(record).get(10, TimeUnit.SECONDS);

// option 2: Spring Message + MessageBuilder (the header mapper converts types)
kafka.send(MessageBuilder.withPayload(message + " (qua MessageBuilder)")
        .setHeader(KafkaHeaders.TOPIC, HEADERS)
        .setHeader(KafkaHeaders.KEY, "k2")
        .setHeader("trace-id", traceId)
        .setHeader("tenant", tenant)
        .build());
```

```bash
curl -X POST 'localhost:8080/api/kafka/k04/headers?message=đơn hàng #1001&tenant=acme'
curl 'localhost:8080/api/logs?channel=kafka.k04'
```

![K04 result: two messages with the same trace-id and tenant; the MessageBuilder one also has spring_json_header_types](/images/results/K04.png "K04 — headers from both send methods")

- Both records carry the same `trace-id` and `tenant=acme` → consumers can stitch together logs from many services by trace id.
- The record sent via `MessageBuilder` has an extra **`spring_json_header_types`** header: Spring records the Java type of each header so the receiver can convert it back (`String`). For a non-Spring consumer it is just extra data.

In Kafka UI, expand a record of `lab.headers` → *Headers* tab:

![Kafka UI: Value tab of a lab.headers record](/images/ui/ku-headers-detail.png "Kafka UI — record details, Headers tab")

## Exercises

1. Stop Kafka (`docker stop lab-kafka`) and call `sync`, `async`, `fire-and-forget` in turn. Which reports the error immediately, which reports it late (after `delivery.timeout.ms` = 60 s), which stays silent? Start Kafka again afterwards.
2. Change `linger.ms` in `application.yml` to `100` and measure `elapsedMicros` for `sync` again. Explain.
3. Design a standard header set for your system (suggestion: `trace-id`, `event-type`, `schema-version`, `source`).

```quiz
[
  {"q": "Which send style is fastest but never tells you about errors?", "options": ["sync", "async + callback", "fire-and-forget", "explicit partition"], "answer": 2, "explain": "fire-and-forget ignores the future: no waiting, no callback."},
  {"q": "Which thread runs the async send callback?", "options": ["Tomcat's HTTP thread", "The producer network thread (kafka-producer-network-thread)", "The consumer thread", "A new thread each time"], "answer": 1, "explain": "So the callback must be light and non-blocking."},
  {"q": "What should headers carry?", "options": ["The full order data", "Metadata such as trace-id, tenant, schema version", "User passwords", "The record's offset"], "answer": 1, "explain": "Headers are metadata separate from the payload, used for routing and tracing."},
  {"q": "Why does the MessageBuilder record have a spring_json_header_types header?", "options": ["Kafka requires it", "Spring records the Java types of headers so the receiver converts them correctly", "To compress data", "To encrypt headers"], "answer": 1, "explain": "DefaultKafkaHeaderMapper adds it when mapping non-byte[] headers."}
]
```
