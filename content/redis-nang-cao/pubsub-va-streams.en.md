---
objectives:
  - Use Redis Pub/Sub with fixed channels and patterns; understand its fire-and-forget nature (case R13)
  - Use Redis Streams: XADD, consumer groups, XACK, the Pending Entries List, XCLAIM (case R14)
  - Compare Pub/Sub, Streams and Kafka to choose the right tool
---

## Two messaging models in Redis

![Pub/Sub: publisher → channel → currently connected subscribers, nothing stored; Streams: XADD into a log, a consumer group reads, XACK, the PEL keeps unacked messages](/images/diagrams/redis-pubsub-streams.svg "Pub/Sub and Streams")

| | Pub/Sub | Streams |
|---|---|---|
| Messages stored? | **No** — delivered to connected subscribers, then forgotten | **Yes** — a durable log (per AOF/RDB) |
| Subscriber offline | Message lost | Resumes from where it left off |
| Load sharing | No — every subscriber receives | A consumer group splits messages among consumers |
| Acknowledgement | None | `XACK`; unacked → stays in the **PEL** |
| Used for | Real-time notifications, local cache invalidation, online chat | Job queues, small event logs, a Kafka substitute at moderate load |

## Pub/Sub — R13

```java
container.addMessageListener(chat, new ChannelTopic("lab:chat"));     // SUBSCRIBE lab:chat
container.addMessageListener(news, new PatternTopic("lab:news:*"));   // PSUBSCRIBE lab:news:*

Long receivers = redis.convertAndSend(channel, message);              // PUBLISH → number of subscribers reached
```

```bash
curl -X POST 'localhost:8080/api/redis/r13/publish?channel=lab:chat&message=xin chào'
curl -X POST 'localhost:8080/api/redis/r13/publish?channel=lab:news:sport&message=goal!'
curl -X POST 'localhost:8080/api/redis/r13/publish?channel=lab:news:tech&message=Redis 8 ra mắt'
curl -X POST 'localhost:8080/api/redis/r13/publish?channel=lab:nobody&message=không ai nghe'
curl 'localhost:8080/api/logs?channel=redis.r13'
```

![R13 result: lab:chat 1 receiver; lab:news:sport and lab:news:tech match pattern lab:news:*; lab:nobody 0 receivers — message lost](/images/results/R13.png "R13 — channels, patterns and a message nobody receives")

- `lab:chat` → `receivers = 1`, the `[chat]` listener receives it.
- `lab:news:sport`, `lab:news:tech` → the same `[news]` listener via pattern `lab:news:*`; the log shows both the pattern and the actual channel.
- `lab:nobody` ("nobody is listening") → `receivers = 0`: **the message is gone**, with no way to get it back.

RedisInsight has a *Pub/Sub* tab to subscribe (pattern `*`) and watch messages live — the screenshot was taken while publishing three test messages to `lab:chat`, `lab:news:sport`, `lab:news:tech`:

![RedisInsight: Pub/Sub tab, 3 messages on lab:news:tech, lab:chat, lab:news:sport](/images/ui/ri-pubsub.png "RedisInsight — watching Pub/Sub")

## Streams — R14

A Redis Stream is an **append-only log** with increasing IDs (`<ms>-<seq>`) — a miniature Kafka inside one key.

```java
// Producer: XADD lab:stream:orders MAXLEN ~ 1000 * orderId .. note ..
redis.opsForStream().add(StreamRecords.newRecord().in(STREAM).ofMap(Map.of("orderId", orderId, "note", note)),
        XAddOptions.maxlen(1000).approximateTrimming(true));

// Consumer: XREADGROUP GROUP order-workers worker-1 ... (StreamMessageListenerContainer, autoAck = false)
void onMessage(MapRecord<String, String, String> record) {
    if (record.getValue().getOrDefault("note", "").contains("fail")) return;   // error → NO ack → stays in the PEL
    redis.opsForStream().acknowledge(STREAM, GROUP, record.getId());           // XACK
}

// Recovery: worker-2 claims messages pending for too long
redis.opsForStream().claim(STREAM, GROUP, "worker-2", Duration.ofMillis(minIdleMs), ids);  // XCLAIM
```

```bash
curl -X POST 'localhost:8080/api/redis/r14/stream?orderId=order-1&note=ok'
curl -X POST 'localhost:8080/api/redis/r14/stream?orderId=order-2&note=fail'
curl -X POST 'localhost:8080/api/redis/r14/stream?orderId=order-3&note=ok'
sleep 2
curl localhost:8080/api/redis/r14/stream                          # XLEN, XINFO GROUPS, XPENDING
curl -X POST 'localhost:8080/api/redis/r14/stream/claim?minIdleMs=1000'
curl localhost:8080/api/redis/r14/stream
curl 'localhost:8080/api/logs?channel=redis.r14'
```

![R14 result: worker-1 XACKs order-1 and order-3; order-2 fails and stays in the PEL (pending 1); worker-2 XCLAIMs order-2, reprocesses, XACKs; pending 0, consumers 2](/images/results/R14.png "R14 — consumer group, PEL and XCLAIM")

1. `worker-1` processes `order-1` → `XACK`, `order-3` → `XACK`.
2. `order-2` (note=fail) → **no ack** (`KHÔNG ack (nằm trong PEL)` = "NOT acked (in the PEL)") → `XINFO GROUPS` reports `pending = 1`, and `XPENDING` shows the owning consumer and idle time.
3. `claim?minIdleMs=1000` → `worker-2` **XCLAIM**s `order-2`, reprocesses it and `XACK`s.
4. Afterwards `pending = 0` and the group has **2 consumers**. No message was lost even though worker-1 "failed".

![RedisInsight: Stream lab:stream:orders with 3 orderId/note entries](/images/ui/ri-stream.png "RedisInsight — stream contents")

![RedisInsight: Consumer Groups tab of lab:stream:orders: group order-workers, 2 consumers, pending 0](/images/ui/ri-stream-groups.png "After XCLAIM: 2 consumers, nothing pending")

> Redis 6.2+ has `XAUTOCLAIM`, combining "find overdue pending + claim" into one command. Count `deliveries` in `XPENDING` to move repeatedly failing messages to a "dead letter" stream.

## Redis Streams or Kafka?

| Criterion | Redis Streams | Kafka |
|---|---|---|
| Capacity | Bounded by RAM | Disk, terabytes |
| Throughput / scaling | One key lives on **one** node | Partitions spread over many brokers |
| Long retention, deep replay | Limited (usually `MAXLEN`) | Days/weeks of retention, compaction |
| Ecosystem | Simple, available wherever Redis is | Connect, Streams, Schema Registry |
| Latency | Very low (< 1 ms) | Low (a few ms) |

Rule of thumb: internal job queues at moderate load where you already run Redis → **Streams**. An event stream that is the "backbone" between many systems, needing long retention and replay → **Kafka**.

## Exercises

1. Stop the app (or the listener container), publish to `lab:chat`, then start it again. Does the message arrive? Repeat with the stream.
2. Add consumer `worker-3` to the same group: how are new messages distributed?
3. Write a periodic job: messages with `deliveries ≥ 3` → `XADD lab:stream:orders:dlq` and `XACK` in the original stream.

```quiz
[
  {"q": "PUBLISH returns receivers = 0. What does that mean?", "options": ["Redis error", "No subscriber received it; the message is lost", "The message is waiting", "The message went to a stream"], "answer": 1, "explain": "Pub/Sub does not store messages."},
  {"q": "Which channels does PSUBSCRIBE lab:news:* receive from?", "options": ["Only lab:news", "Every channel starting with lab:news:", "Every channel", "lab:chat"], "answer": 1, "explain": "Glob-style pattern."},
  {"q": "Where is a message that was delivered but not XACKed?", "options": ["Deleted", "In the group's Pending Entries List (PEL)", "In a Pub/Sub channel", "In a DLT"], "answer": 1, "explain": "XPENDING lists it, XCLAIM transfers ownership."},
  {"q": "When should you choose Kafka over Redis Streams?", "options": ["A small queue inside one service", "A large event stream between many systems that needs long retention and replay", "When you need < 1ms latency", "When you only have Redis"], "answer": 1, "explain": "Kafka stores on disk and scales by partition."}
]
```
