---
objectives:
  - Understand how Kafka picks a partition from the key and why "same key → same partition"
  - Verify per-key ordering while consumers run in parallel (case K02, concurrency=3)
  - Assign partitions manually without a consumer group and control listener lifecycle (case K18)
---

## The key decides the partition

When a record has a key, the default partitioner computes:

```text
partition = toPositive(murmur2(keyBytes)) % numPartitions
```

Consequences:

- **Same key → always the same partition** (as long as the partition count does not change).
- A partition is read by only **one consumer in the group** at a time → events with the same key are processed **sequentially, in order**.
- Adding partitions to a live topic moves keys around → per-key ordering breaks during the transition. Pick a large enough partition count up front.

![4 customers C1..C4 hashed into partitions 0 and 2; partition 1 is empty](/images/diagrams/kafka-key-partition.svg "Key → partition: ordered within a partition, no order across partitions")

## Case K02 — per-customer ordering

```java
// send seq 1..5 for each customer C1..C4, key = customerId
futures.add(kafka.send(ORDERS, customer, event));

@KafkaListener(id = "k02-orders", topics = ORDERS, groupId = "lab-orders", concurrency = "3")
public void onOrder(OrderEvent order, @Header(KafkaHeaders.RECEIVED_KEY) String key, ...) {
    Integer prev = lastSeq.put(key, order.seq());
    boolean ok = prev == null || order.seq() > prev || order.seq() == 1;
    if (!ok) outOfOrder.incrementAndGet();
    log.add("kafka.k02", "%s seq=%d → partition %d offset %d %s", ...);
}
```

`concurrency = "3"` creates **3 consumers** in group `lab-orders`, each owning one of the 3 partitions of `lab.orders`. The listener checks that each customer's `seq` always increases.

```bash
curl -X POST 'localhost:8080/api/kafka/k02/orders?customers=4&perCustomer=5'
sleep 2
curl localhost:8080/api/kafka/k02/stats
curl 'localhost:8080/api/logs?channel=kafka.k02&limit=20'
```

![K02 result: C1, C3 → partition 0; C2, C4 → partition 2; outOfOrder = 0](/images/results/K02.png "K02 — 20 orders, 4 customers, none out of order")

Analysis:

- `partitionByCustomer = {C1: 0, C2: 2, C3: 0, C4: 2}` — the 4 keys hash into partitions 0 and 2; **partition 1 gets nothing**. This *skew* is common when there are few keys.
- The log shows threads `kafka-14` (partition 0) and `kafka-16` (partition 2) **interleaving** — real parallelism — yet each customer's `seq` still goes 1 → 5 in order.
- `outOfOrder = 0`, and `lastSeqByCustomer` is 5 for all four customers.

In Kafka UI, topic `lab.orders`: the *Overview* tab shows messages per partition (partition 1 is empty), the *Messages* tab shows key/partition pairs.

![Kafka UI: Overview of lab.orders per partition](/images/ui/ku-orders-overview.png "lab.orders — messages per partition")

![Kafka UI: Messages of lab.orders, Key column C1..C4 and Partition 0/2](/images/ui/ku-orders-messages.png "The same key always sits in the same partition")

On *Consumers → lab-orders*, expand the topic to see that **each partition is owned by a different consumer ID**:

![Kafka UI: consumer group lab-orders with 3 members, one partition each](/images/ui/ku-group-orders.png "Group lab-orders: 3 consumers ↔ 3 partitions")

## Case K18 — manual partition assignment

You do not always need a consumer group. Sometimes you want to **read only partition 0, always from offset 0** (inspection tools, rebuilding state…). Use *manual assignment*: no rebalancing, no load sharing.

```java
@KafkaListener(id = "k18-partition0", groupId = "lab-orders-p0", autoStartup = "false",
        topicPartitions = @TopicPartition(topic = ORDERS,
                partitionOffsets = @PartitionOffset(partition = "0", initialOffset = "0")))
public void onOrder(OrderEvent order, @Header(KafkaHeaders.OFFSET) long offset) { ... }
```

`autoStartup = "false"` means the container does not start on its own; the lab exposes REST endpoints that drive its lifecycle through `KafkaListenerEndpointRegistry`:

```bash
curl localhost:8080/api/kafka/containers                         # list all containers
curl -X POST localhost:8080/api/kafka/containers/k18-partition0/start
sleep 3
curl -X POST localhost:8080/api/kafka/containers/k18-partition0/pause
curl -X POST localhost:8080/api/kafka/containers/k18-partition0/stop
curl 'localhost:8080/api/logs?channel=kafka.k18'
```

![K18 result: start → assigned lab.orders-0; reads offsets 0..9 of partition 0 (C1 and C3 only)](/images/results/K18.png "K18 — partition 0 only, from offset 0, then pause and stop")

- After `start`, `assigned = ["lab.orders-0"]` and the listener reads **offsets 0 → 9** — exactly the 10 orders of C1 and C3 (the two customers in partition 0 from K02).
- `pause` only *requests* a pause (`pauseRequested: true`); the container stops fetching data but keeps its connection and does not leave the group.
- `stop` releases everything: `running: false`, `assigned: []`. The next `start` reads from offset 0 again because of `initialOffset = "0"`.

## Exercises

1. Send `customers=12&perCustomer=3`. Are the three partitions more balanced? Note `partitionByCustomer`.
2. In Kafka UI increase the partitions of `lab.orders` to 6 and rerun K02. Which customers move? What could happen to ordering on a live system?
3. Pause container `k02-orders` (`POST /api/kafka/containers/k02-orders/pause`), send orders, then check `GET /api/kafka/k16/groups/lab-orders/lag` (the Admin lesson explains lag).

```quiz
[
  {"q": "At what scope does Kafka guarantee ordering?", "options": ["Whole topic", "Within a partition", "Within a consumer group", "Within a broker"], "answer": 1, "explain": "Only within a partition; to keep order for one entity, use the same key."},
  {"q": "In K02, why did partition 1 get no orders?", "options": ["Partition 1 is broken", "The hashes of the 4 keys C1..C4 only fell into partitions 0 and 2", "The second consumer was off", "Kafka reserves partition 1 for the DLT"], "answer": 1, "explain": "With few keys the hash distribution can be uneven: data skew."},
  {"q": "What does concurrency=3 on a 3-partition topic mean?", "options": ["3 threads read the same partition", "3 consumers in the group, each owning one partition", "3 different groups", "Each message is sent 3 times"], "answer": 1, "explain": "A partition belongs to one consumer per group; concurrency above the partition count leaves consumers idle."},
  {"q": "How does manual assignment (@TopicPartition) differ from a consumer group?", "options": ["Offsets cannot be stored", "No rebalancing; the application picks the partitions (and starting offset)", "It reads twice as fast", "It only works with transactions"], "answer": 1, "explain": "The consumer assigns partitions itself; Kafka does not redistribute them when other consumers join."}
]
```
