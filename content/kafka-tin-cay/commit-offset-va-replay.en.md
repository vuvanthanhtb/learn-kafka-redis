---
objectives:
  - Understand when offsets are committed and how commit timing maps to at-most-once / at-least-once
  - Commit yourself with Acknowledgment.acknowledge() and hand a message back with nack() (case K07)
  - Re-read old data with seek: to the beginning, to an offset, to a timestamp (case K14)
---

## Committed offset = "processed up to here"

A consumer group stores one number per partition: **the offset of the next record to read**. When a consumer restarts (or a partition moves to another consumer after a rebalance), reading resumes from the committed offset.

The order of *processing* and *committing* decides delivery semantics:

| Order | If it crashes in between | Semantics |
|---|---|---|
| Commit **first**, process later | The record is skipped | at-most-once (may lose) |
| Process **first**, commit later | The record is processed again | **at-least-once** (may duplicate) |
| Process + commit in **one transaction** | No loss, no duplicate (within Kafka) | exactly-once (Transactions lesson) |

Spring Kafka defaults to `AckMode.BATCH`: it commits after the listener has handled all records from one `poll()` → at-least-once. Because "may duplicate" is the default, **consumers should be idempotent** (lesson C01).

## Case K07 — manual commit and nack

A dedicated factory with `AckMode.MANUAL_IMMEDIATE`: commit only when the code calls `acknowledge()`, and commit **immediately** (no batching).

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
        ack.nack(Duration.ofSeconds(1));          // no commit, seek back, redeliver after 1s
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

![K07 result: a normal record is ACKed and offset+1 committed; the record containing nack is NACKed, redelivered and then ACKed](/images/results/K07.png "K07 — ACK, NACK, then redelivery")

Reading the log (the messages are "đơn bình thường" = "normal order" and "hãy nack tôi" = "please nack me"):

1. Normal record → `ACK (commit offset N+1)`: the committed offset is always the **next position**, not the offset just processed.
2. Record containing "nack" → `NACK ... giao lại sau 1s` ("redeliver after 1s"). `nack()` **seeks** the consumer back to that offset and pauses; later records in the partition must wait too.
3. A few seconds later the same offset is delivered again → this time it is processed (`xử lý xong` = "done") and `ACK`ed. The lab keeps a `nacked` set so each offset is nacked only once — otherwise the record would be nacked forever.

> `nack` helps with transient errors (DB busy). For repeating errors, use an error handler with a retry limit + DLT (next lesson) so the partition is not blocked forever.

## Case K14 — replay with seek

Because Kafka keeps data after it is read, a consumer can **rewind**: reprocess after a bug fix, rebuild a cache/projection, or debug. The lab extends `AbstractConsumerSeekAware` to get `seekToBeginning()`, `seekToEnd()`, `seekToTimestamp()` and the `seek(topic, partition, offset)` callback.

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

![K14 result: reads offsets 5..9; seek to offset 2 rereads 2..9; seek to the beginning rereads from 0](/images/results/K14.png "K14 — new reads, replay from offset 2, replay from the beginning")

- The topic already held 5 records from an earlier run, so the new events sit at **offsets 5 → 9**.
- `seek offset=2` → the consumer rereads **2, 3, 4, 5…9**: old and new records alike.
- `seek beginning` → rereads from **offset 0**.
- A seek is applied on the **next `poll()`** of the consumer thread, so there is a delay of a few seconds. Seeking does not change the committed offset until records are processed and committed again.

Kafka UI shows group `lab-replay` with *current offset* = *end offset* once the replay finishes:

![Kafka UI: Messages of topic lab.replay](/images/ui/ku-replay.png "lab.replay — events can be reread at any time")

Outside code, you can **reset a whole group's offsets** with the CLI while the group is stopped:

```bash
docker exec lab-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group lab-replay --topic lab.replay --reset-offsets --to-earliest --execute
```

## Exercises

1. Change K07's `AckMode` to `MANUAL` (without `_IMMEDIATE`). How does commit timing differ?
2. Call K14 with `from=timestamp&value=<epoch ms one minute ago>`. Where does the consumer start rereading?
3. Scenario: the loyalty-points service had a bug for 2 hours. How do you use replay to fix it without awarding points twice? (Hint: combine with idempotency.)

```quiz
[
  {"q": "Process first, then commit — which semantics?", "options": ["at-most-once", "at-least-once", "exactly-once", "no guarantee"], "answer": 1, "explain": "A crash after processing but before commit → the record is redelivered → possible duplicate."},
  {"q": "After ACKing the record at offset 7, which offset is committed?", "options": ["6", "7", "8", "0"], "answer": 2, "explain": "The committed offset is the position of the next record to read."},
  {"q": "What does ack.nack(Duration.ofSeconds(1)) do?", "options": ["Deletes the record", "Sends the record to the DLT", "Does not commit, seeks back to this record and redelivers after 1 second", "Commits and skips"], "answer": 2, "explain": "Later records in the partition wait too."},
  {"q": "Why can Kafka replay when traditional queues usually cannot?", "options": ["Kafka is faster", "Kafka keeps data per retention, reading does not delete, and consumers manage their own offsets", "Kafka has transactions", "Kafka uses ZooKeeper"], "answer": 1, "explain": "A durable log is the foundation of replay."}
]
```
