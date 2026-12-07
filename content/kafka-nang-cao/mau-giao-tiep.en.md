---
objectives:
  - Build synchronous request/reply on top of Kafka with ReplyingKafkaTemplate and @SendTo (case K11)
  - Filter records at the container level with RecordFilterStrategy (case K12)
  - Send several message types on one topic and route by type with @KafkaHandler (case K13)
---

## Request/Reply — K11

Kafka is asynchronous by nature, but sometimes you need "ask and wait for the answer" while still going through Kafka (reuse existing infrastructure, auditing, decoupling services). `ReplyingKafkaTemplate` does this:

![The client sends a request with REPLY_TOPIC and CORRELATION_ID headers; the server @SendTo replies to the reply topic; the template matches the reply by correlation id](/images/diagrams/kafka-request-reply.svg "Request/Reply over Kafka")

```java
// Client
var request = new ProducerRecord<String, Object>(RPC_REQUEST, symbol, new QuoteRequest(symbol, quantity));
var reply = replying.sendAndReceive(request).get(10, TimeUnit.SECONDS);

// Server
@KafkaListener(id = "k11-rpc-server", topics = RPC_REQUEST, groupId = "lab-rpc-server")
@SendTo                                     // no topic given → use the REPLY_TOPIC header sent by the client
public QuoteReply handle(QuoteRequest request) { ... return new QuoteReply(...); }
```

- The template adds headers `kafka_replyTopic = lab.rpc.reply` and a random `kafka_correlationId`.
- The server returns an object → Spring sends it to the reply topic, **copying the correlation id**.
- The template has its own listener container (group `lab-rpc-client`) reading `lab.rpc.reply` and completes the waiting `CompletableFuture` by correlation id.

```bash
curl 'localhost:8080/api/kafka/k11/quote?symbol=FPT&quantity=10'
curl 'localhost:8080/api/kafka/k11/quote?symbol=VNM&quantity=100'
```

![K11 result: FPT x10 = 7983.40 round trip 23ms; VNM x100 = 95141.00 round trip 12ms; servedBy kafka-2](/images/results/K11.png "K11 — two price quotes through Kafka")

- Round trips of **23 ms** and **12 ms**: two topics and two polls, slower than a direct HTTP call but still small.
- `servedBy = kafka-2`: the server-side consumer thread that handled the request (`server báo giá` = "server quotes").

![Kafka UI: the VNM reply record in lab.rpc.reply with headers kafka_correlationId and __TypeId__ QuoteReply](/images/ui/ku-rpc-reply.png "lab.rpc.reply — replies carry the correlation id")

> With several client instances, each must get **its own replies**: either one reply topic per instance, or a shared multi-partition topic with a fixed `REPLY_PARTITION` header per instance. And don't overuse it: request/reply gives up the temporal decoupling that is Kafka's strength.

## Record filtering — K12

A consumer often cares about only part of a topic. Instead of `if (...) return;` in every listener, declare a `RecordFilterStrategy` — returning **true** means **discard** the record:

```java
@Bean
RecordFilterStrategy<Object, Object> lowPriorityFilter() {
    return rec -> rec.value() instanceof OrderEvent o && o.priority() == OrderEvent.Priority.LOW;
}

@KafkaListener(id = "k12-filter", topics = FILTER, groupId = "lab-filter", filter = "lowPriorityFilter")
public void onOrder(OrderEvent order) { ... }
```

```bash
curl -X POST localhost:8080/api/kafka/k12/filter         # sends F0..F8 with priority LOW, NORMAL, HIGH repeating
curl 'localhost:8080/api/logs?channel=kafka.k12'
```

![K12 result: the listener receives F1 NORMAL, F2 HIGH, F4, F5, F7, F8; F0, F3, F6 (LOW) are filtered](/images/results/K12.png "K12 — 9 orders sent, 6 reach the listener")

- 9 orders sent, the listener receives **6** (`F1, F2, F4, F5, F7, F8`); `F0, F3, F6` (LOW) are filtered.
- Filtered records are still **committed** (default) — they are not reread.
- Filtering still fetches and deserializes the records. If most data is discarded, split topics by type at the producer instead.

![Kafka UI: topic lab.filter holds all 9 orders F0..F8 at offsets 0..8](/images/ui/ku-filter.png "lab.filter — the topic still holds all 9 orders")

## Several message types on one topic — K13

Putting related events (same entity, ordering matters) on one topic is a common design. Spring's JSON serializer adds a `__TypeId__` header = class name; the receiver uses a **class-level** `@KafkaListener` with `@KafkaHandler` methods chosen by type:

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

![K13 result: Email → email handler, Sms → sms handler, Push → default handler](/images/results/K13.png "K13 — routing by payload type")

- `Email` and `Sms` reach their own handlers; `Push` has no dedicated handler, so it falls into the **default handler** (`handler mặc định nhận …` = "default handler received …").
- The type is chosen from the `__TypeId__` header — visible in Kafka UI:

![Kafka UI: the __TypeId__ header of a lab.notifications record is com.lab.kafkaredis.kafka.model.Notification$Push](/images/ui/ku-notifications-headers.png "The __TypeId__ header decides the handler")

> `__TypeId__` ties consumers to the producer's **Java class names**. Across teams/languages, prefer a logical type header (`event-type: email.requested`) with `spring.json.type.mapping`, or a schema registry (Avro/Protobuf).

## Exercises

1. Stop the K11 server (`POST /api/kafka/containers/k11-rpc-server/stop`) and request a quote. Which error, after how long? Start it again.
2. Change the K12 filter to accept only `HIGH` orders. What does `ackDiscarded` mean?
3. Add a `Notification.Webhook` type but **no** handler. What happens? And if you remove the default handler?

```quiz
[
  {"q": "How does ReplyingKafkaTemplate match a reply to its request?", "options": ["Offset", "The correlation id header", "The record key", "Timestamp"], "answer": 1, "explain": "The server copies the correlation id into the reply."},
  {"q": "RecordFilterStrategy returns true. What does that mean?", "options": ["Keep the record", "Discard the record (the listener is not called)", "Send it to the DLT", "Retry"], "answer": 1, "explain": "true = discard."},
  {"q": "How does @KafkaHandler choose a method?", "options": ["Partition", "The payload's type after deserialization (from the __TypeId__ header)", "Key", "Topic name"], "answer": 1, "explain": "The payload's Java type decides the handler."},
  {"q": "Downside of the __TypeId__ header when integrating many teams?", "options": ["Huge bandwidth", "Couples consumers to the producer's Java class names", "No JSON support", "Breaks ordering"], "answer": 1, "explain": "Use type mappings or a schema registry to decouple."}
]
```
