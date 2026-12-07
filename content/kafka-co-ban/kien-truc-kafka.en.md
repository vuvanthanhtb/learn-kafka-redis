---
objectives:
  - Explain brokers, topics, partitions, offsets, producers, consumers and consumer groups
  - Understand why Kafka is a "log" rather than a delete-on-read queue
  - Send and receive your first message with KafkaTemplate and @KafkaListener (case K01)
  - Read the returned metadata (topic, partition, offset, timestamp) and match it in Kafka UI
---

## Kafka is a distributed commit log

Think of Kafka as an **append-only notebook**. Producers write new lines at the end; consumers read from some position and **remember how far they got**. Reading does **not delete** anything — data stays until retention expires (`retention.ms`, 7 days by default) or it is compacted.

![Producer writes to a 3-partition topic; each partition is a sequence of increasing offsets; a consumer group shares the partitions](/images/diagrams/kafka-anatomy.svg "Kafka anatomy: topic → partition → offset → consumer group")

| Concept | Meaning |
|---|---|
| **Broker** | A Kafka server. The lab has 1 broker (KRaft, also the controller). |
| **Topic** | The name of an event stream, e.g. `lab.orders`. |
| **Partition** | A topic is split into partitions — the unit of parallelism and the unit of **ordering**. |
| **Offset** | Position of a record *within a partition*, increasing from 0, never reused. |
| **Producer** | Writes records `(key, value, headers, timestamp)` to a topic. |
| **Consumer group** | Consumers sharing a `group.id`; Kafka assigns partitions to members and stores the group's **committed offsets** in the internal topic `__consumer_offsets`. |

The big difference from a traditional queue (RabbitMQ, SQS): **many groups can read the same topic independently**, and a group can **rewind** (replay) old data.

## Case K01 — basic send/receive

Lab code (`K01BasicCase.java`):

```java
public Map<String, Object> send(String message) throws Exception {
    // no key → the "sticky" partitioner chooses the partition
    return KafkaSupport.meta(kafka.send(BASIC, message).get(10, TimeUnit.SECONDS));
}

@KafkaListener(id = "k01-basic", topics = BASIC, groupId = "lab-basic")
public void onMessage(String message,
                      @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                      @Header(KafkaHeaders.OFFSET) long offset) {
    log.add("kafka.k01", "nhận '%s' (partition=%d, offset=%d)", message, partition, offset);
}
```

- `kafka.send(topic, value)` returns a `CompletableFuture<SendResult>`; `.get()` waits for the broker to acknowledge and returns `RecordMetadata` (partition, offset, timestamp).
- The lab producer uses `acks=all` and `enable.idempotence=true` (see `application.yml`): the broker only answers once every in-sync replica has the write, and producer retries never create duplicates.
- `@KafkaListener` creates a *listener container*: a background thread that keeps calling `poll()` and invokes your method for each record.

### Run the lab

```bash
curl -X POST 'localhost:8080/api/kafka/k01/basic?message=xin chào Kafka'
curl -X POST 'localhost:8080/api/kafka/k01/basic?message=tin nhắn thứ hai'
curl -X POST 'localhost:8080/api/kafka/k01/basic?message=tin nhắn thứ ba'
curl 'localhost:8080/api/logs?channel=kafka.k01'
```

### Result

![K01 result: three messages land in partition 2 at offsets 0, 1, 2; the consumer receives them in order](/images/results/K01.png "K01 — producer gets metadata, consumer sees the same partition/offset")

Reading the result (the log line `nhận '…'` means "received '…'"):

1. All three messages went to **partition 2**, offsets **0 → 1 → 2**. With no key, Kafka uses the **sticky partitioner**: consecutive records stick to one partition until the batch is full or `linger.ms` expires, giving bigger batches and fewer requests. You may see a different partition — that is fine.
2. `timestamp` is when the producer created the record (`CreateTime`), in epoch millis.
3. The consumer (thread `kafka-5`) receives all three, in offset order, a few ms after sending.

In Kafka UI, the *Messages* tab of `lab.basic` shows the same records with their offsets and partitions (the screenshot was taken after K03 too, so it also contains the `hello-*` messages).

![Kafka UI: Messages tab of lab.basic](/images/ui/ku-basic-messages.png "Kafka UI — records in lab.basic")

## Key takeaways

- **Ordering is only guaranteed within a partition.** To keep related events in order, give them the same key (next lesson).
- Offsets belong to a **partition**, not a topic: `partition 0 offset 5` and `partition 2 offset 5` are different records.
- Consumers do not "take" messages: after group `lab-basic` reads them, another group can still read from the beginning.

## Exercises

1. Send 20 messages in a loop: `for i in $(seq 1 20); do curl -s -X POST "localhost:8080/api/kafka/k01/basic?message=m$i" >/dev/null; done`. How many partitions do they land in? Why?
2. In Kafka UI open *Consumers → lab-basic* and look at the *current offset* and *end offset* per partition.
3. In Kafka UI click **Produce Message** on `lab.basic` with any value. Does the `kafka.k01` log receive it? Is the value wrapped in `"` quotes, and why? (Hint: the app's producer uses a JSON serializer.)

```quiz
[
  {"q": "What is an offset in Kafka?", "options": ["A record's position in the whole topic", "A record's position within one partition, increasing and never reused", "The time a record was written", "How many times a consumer read the record"], "answer": 1, "explain": "Each partition has its own offset sequence starting at 0."},
  {"q": "After group lab-basic reads a message, what happens to it on the broker?", "options": ["It is deleted immediately", "It is kept until retention expires or it is compacted", "It moves to a DLT", "It is marked read for every group"], "answer": 1, "explain": "Kafka is a log: reading does not delete; each group stores its own offsets."},
  {"q": "The three keyless K01 messages all went to partition 2. Why?", "options": ["The topic has only 1 partition", "The sticky partitioner keeps consecutive records in one partition to build larger batches", "Kafka always writes to the last partition", "The group has only one consumer"], "answer": 1, "explain": "Since Kafka 2.4, keyless records use the sticky partitioner instead of per-record round-robin."},
  {"q": "What does acks=all mean?", "options": ["The producer does not wait for acknowledgement", "The leader answers as soon as it has written", "The broker acknowledges only when every in-sync replica has written", "Consumers must ack each message"], "answer": 2, "explain": "acks=all (=-1) gives the highest durability; combine with min.insync.replicas on a real cluster."}
]
```
