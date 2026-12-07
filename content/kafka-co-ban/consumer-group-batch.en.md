---
objectives:
  - Distinguish two models: load sharing inside one group (competing consumers) and broadcast across groups (pub-sub)
  - Read the partition → consumer assignment in Kafka UI (case K05)
  - Use a batch listener to receive a whole poll at once and understand max.poll.records (case K06)
---

## One topic, many ways to consume

Kafka has no separate "queue" and "topic" like JMS. On the same topic you get either behaviour just by choosing `group.id`:

- **Same group** → consumers **share the partitions**: each message is processed by only one consumer in the group (load balancing).
- **Different groups** → each group has its own offsets, so **each group receives every message** (publish–subscribe).

![Group A with 3 consumers shares 3 partitions; group B with 1 consumer reads all 3](/images/diagrams/kafka-consumer-groups.svg "Load sharing within a group, broadcast across groups")

## Case K05 — load sharing and broadcast

```java
@KafkaListener(id = "k05-group-a", topics = BROADCAST, groupId = "lab-broadcast-a", concurrency = "3")
public void groupA(String msg, @Header(KafkaHeaders.RECEIVED_PARTITION) int partition) { ... }

@KafkaListener(id = "k05-group-b", topics = BROADCAST, groupId = "lab-broadcast-b")
public void groupB(String msg, @Header(KafkaHeaders.RECEIVED_PARTITION) int partition) { ... }
```

```bash
curl -X POST 'localhost:8080/api/kafka/k05/broadcast?count=9'
sleep 2
curl 'localhost:8080/api/logs?channel=kafka.k05'
```

![K05 result: group A — 3 threads kafka-27/28/29, one partition each; group B — one thread kafka-26 receives all 9](/images/results/K05.png "K05 — 9 messages: group A shares them, group B gets all")

Reading the log (`msg-1 từ partition 0` = "msg-1 from partition 0"):

- **Group A** has 3 threads: `kafka-27` only receives from partition 0 (msg-1, msg-4), `kafka-28` only partition 1 (msg-0, 7, 8), `kafka-29` only partition 2 (msg-2, 3, 5, 6). Total 9 — no duplicates, nothing missing.
- **Group B** has only `kafka-26` but receives **all 9/9**, reading partitions 0 → 1 → 2. Order across partitions is not guaranteed.
- Messages per partition are uneven (2/3/4) because keys `key-0…key-8` hash unevenly — as in K02.

Kafka UI shows the difference clearly on the *Consumers* page:

![Kafka UI: lab-broadcast-a — 3 members, one consumer ID per partition](/images/ui/ku-group-broadcast-a.png "lab-broadcast-a: 3 members share 3 partitions")

![Kafka UI: lab-broadcast-b — 1 member owns all 3 partitions](/images/ui/ku-group-broadcast-b.png "lab-broadcast-b: 1 member owns all 3 partitions")

![Kafka UI: the lab's consumer groups](/images/ui/ku-groups.png "Consumer groups — one per case")

> **Rebalance:** when a consumer joins or leaves the group (deploy, crash, scale), the group coordinator reassigns partitions. The group pauses processing during a rebalance. If there are **more** consumers than partitions, the extras sit idle — the partition count caps a group's parallelism.

## Case K06 — batch listener

By default a listener receives **one record** at a time. For work with a high fixed cost (bulk DB writes, bulk APIs, Redis pipelines), receiving **the whole batch** from one poll is much more efficient.

```java
@KafkaListener(id = "k06-batch", topics = BATCH, groupId = "lab-batch", batch = "true",
        properties = {"max.poll.records=50", "fetch.min.bytes=10000", "fetch.max.wait.ms=300"})
public void onBatch(List<ConsumerRecord<String, Object>> records) {
    Map<Integer, Long> perPartition = records.stream()
            .collect(Collectors.groupingBy(ConsumerRecord::partition, TreeMap::new, Collectors.counting()));
    log.add("kafka.k06", "lô %d bản ghi, theo partition %s", records.size(), perPartition);
}
```

- `max.poll.records=50` — each `poll()` returns at most 50 records.
- `fetch.min.bytes=10000` + `fetch.max.wait.ms=300` — the broker waits to gather ~10 KB (or up to 300 ms) before answering, so batches are fuller.

```bash
curl -X POST 'localhost:8080/api/kafka/k06/batch?count=300'
sleep 2
curl 'localhost:8080/api/logs?channel=kafka.k06'
```

![K06 result: 6 batches × 50 records; a batch holds records from 1 or 2 partitions](/images/results/K06.png "K06 — 300 records become 6 batches of 50")

- 300 records → **6 batches × 50** (`lô 50 bản ghi` = "batch of 50 records"), exactly `max.poll.records`.
- A batch can contain records from **several partitions** (`{0=48, 1=2}`) — this listener uses one consumer owning all 3 partitions. If processing needs per-key order, group by partition/key inside the batch.
- Offsets for the whole batch are committed **after** the method returns. An error in the middle → by default the whole batch is redelivered (use `BatchListenerFailedException` to point at the bad record).

![Kafka UI: Overview of lab.batch — 300 messages across 3 partitions](/images/ui/ku-batch-overview.png "lab.batch — 300 messages across 3 partitions")

## Exercises

1. Change group A's `concurrency` to `5` (edit code and rerun). How many members does Kafka UI show? How many have no partition?
2. Send `count=1000` to K06 and count the batches. Try `max.poll.records=200`.
3. An email service and an audit-log service both need every `order-created` event. Should they share a `group.id`? What about 3 instances of the email service?

```quiz
[
  {"q": "Two services must both receive EVERY message of a topic. How do you configure them?", "options": ["Share one group.id", "Use two different group.ids", "Create two topics", "Set concurrency=2"], "answer": 1, "explain": "Each group has its own offsets, so it receives every message."},
  {"q": "A group with 5 consumers reads a 3-partition topic. What happens?", "options": ["Each partition is split across 5 consumers", "3 consumers get a partition, 2 stay idle", "Kafka creates 2 more partitions", "Configuration error"], "answer": 1, "explain": "A partition belongs to only one consumer in a group."},
  {"q": "What does max.poll.records=50 do in K06?", "options": ["Limits to 50 messages per second", "Each poll returns at most 50 records → batches of at most 50", "Keeps 50 messages in memory", "Reads only the first 50 messages"], "answer": 1, "explain": "300 records give exactly 6 batches of 50."},
  {"q": "When does a rebalance happen?", "options": ["On every send", "When consumers join/leave the group or partitions change", "Every 5 seconds", "When offsets are committed"], "answer": 1, "explain": "The coordinator redistributes partitions among current members."}
]
```
