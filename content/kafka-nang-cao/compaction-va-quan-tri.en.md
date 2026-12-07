---
objectives:
  - Understand log compaction: keep the latest record per key, tombstones delete a key (case K17)
  - Observe the log before and after compaction runs
  - Use AdminClient to create topics, list consumer groups and compute consumer lag (case K16)
---

## Two cleanup policies

| `cleanup.policy` | How it cleans | Used for |
|---|---|---|
| `delete` (default) | Deletes segments older than `retention.ms` / beyond `retention.bytes` | Event streams |
| `compact` | Keeps only the **latest record** per key; a `null` value (**tombstone**) deletes the key | Current state: configuration, user profiles, KTable changelogs, `__consumer_offsets` |

![Log before compaction: user-1 Hà Nội, user-2 Đà Nẵng, user-1 TP.HCM, user-2 null; after compaction: user-1 TP.HCM, user-2 tombstone, which later disappears](/images/diagrams/kafka-compaction.svg "Log compaction and tombstones")

Compaction **does not change the offsets** of kept records — it only leaves "holes". The *active segment* is never compacted, so the lab configures the topic to compact quickly:

```java
TopicBuilder.name(COMPACTED).partitions(1).compact()
        .config(TopicConfig.SEGMENT_MS_CONFIG, "10000")                 // roll the segment after 10s
        .config(TopicConfig.MIN_CLEANABLE_DIRTY_RATIO_CONFIG, "0.01")   // compact as soon as there is a little "dirty" data
        .config(TopicConfig.DELETE_RETENTION_MS_CONFIG, "10000")        // keep tombstones for 10s, then remove them
        .build()
```

![Kafka UI: Settings of lab.compacted with cleanup.policy=compact, segment.ms=10000](/images/ui/ku-compacted-settings.png "lab.compacted topic configuration")

## Case K17 — user address profiles

```java
public Map<String, Object> put(String key, String value) { return meta(kafka.send(COMPACTED, key, value).get()); }
public Map<String, Object> delete(String key)            { return meta(kafka.send(COMPACTED, key, null).get()); } // tombstone

@KafkaListener(id = "k17-compacted", topics = COMPACTED, groupId = "lab-compacted-#{T(java.util.UUID).randomUUID()}")
public void onRecord(ConsumerRecord<String, Object> rec) {
    if (rec.value() == null) view.remove(rec.key());   // rebuild an in-memory "table" from the log
    else view.put(rec.key(), rec.value());
}
```

A random group id on every startup + `auto-offset-reset: earliest` → the app always **rereads the whole topic** to rebuild `view`. This is how a compacted topic serves as a durable data source.

```bash
curl -X PUT 'localhost:8080/api/kafka/k17/compacted/user-1?value=Hà Nội'
curl -X PUT 'localhost:8080/api/kafka/k17/compacted/user-2?value=Đà Nẵng'
curl -X PUT 'localhost:8080/api/kafka/k17/compacted/user-1?value=TP.HCM'
curl -X DELETE localhost:8080/api/kafka/k17/compacted/user-2
curl localhost:8080/api/kafka/k17/compacted          # current view
curl localhost:8080/api/kafka/k17/compacted/raw      # raw log on the broker
sleep 15                                             # wait for the segment to roll
curl -X PUT 'localhost:8080/api/kafka/k17/compacted/user-3?value=Huế'   # write again to roll the segment
sleep 5
curl localhost:8080/api/kafka/k17/compacted/raw
```

![K17 result: view {user-1: TP.HCM}; raw log before compaction offsets 0..3; after compaction offsets 2 TP.HCM, 3 tombstone, 4 Huế](/images/results/K17.png "K17 — raw log before and after compaction")

| When | Raw log on the broker |
|---|---|
| Before | `0 user-1=Hà Nội`, `1 user-2=Đà Nẵng`, `2 user-1=TP.HCM`, `3 user-2=null` |
| After | `2 user-1=TP.HCM`, `3 user-2=null`, `4 user-3=Huế` |

- Offsets 0 and 1 are gone because newer records exist for the same keys; offsets 2 and 3 **keep their numbers**.
- The tombstone (offset 3) **remains** for a while (`delete.retention.ms`) so consumers mid-read can still see the delete; then it is removed too.
- The app's `view` holds only `{user-1: TP.HCM}` (plus `user-3` after the last write).

![Kafka UI: lab.compacted holds offset 2 user-1 TP.HCM, 3 user-2 (tombstone, empty value), 4 user-3 Huế](/images/ui/ku-compacted-messages.png "lab.compacted — only the latest record per key")

## Case K16 — administration with AdminClient

```java
try (Admin admin = Admin.create(kafkaAdmin.getConfigurationProperties())) {
    admin.listTopics().names().get();                                   // list topics
    admin.listGroups(ListGroupsOptions.forConsumerGroups()).all().get(); // list groups + state
    var committed = admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().get();
    var latest = admin.listOffsets(... OffsetSpec.latest() ...).all().get();
    // lag = latest - committed per partition
}
```

```bash
curl -X POST 'localhost:8080/api/kafka/k16/topics?name=lab.demo-admin&partitions=6'
curl localhost:8080/api/kafka/k16/topics
curl localhost:8080/api/kafka/k16/groups
```

**Consumer lag** = the number of records on a partition that the group has not processed yet. It is the single most important consumer health metric: steadily growing lag means the consumer is slower than the producer. The lab creates lag on purpose by pausing consumer `k02-orders`:

```bash
curl -X POST localhost:8080/api/kafka/containers/k02-orders/pause
curl -X POST 'localhost:8080/api/kafka/k02/orders?customers=4&perCustomer=5'
curl localhost:8080/api/kafka/k16/groups/lab-orders/lag        # totalLag 20
curl -X POST localhost:8080/api/kafka/containers/k02-orders/resume
sleep 3
curl localhost:8080/api/kafka/k16/groups/lab-orders/lag        # totalLag 0
```

![K16 result: lab.demo-admin created with 6 partitions; topic list and Stable groups; lab-orders lag 20 while paused (committed 20, end 30 per partition), 0 after resume](/images/results/K16.png "K16 — topics, groups and consumer lag")

- While paused: partitions `lab.orders-0` and `lab.orders-2` both have `committed = 20`, `end = 30` → lag 10 each, **totalLag = 20**.
- After resume: `committed = 30 = end` → **totalLag = 0**.

Kafka UI also shows *current offset*, *end offset* and lag per partition on the group page (screenshot taken while the consumer was paused):

![Kafka UI: group lab-orders, partitions 0 and 2 have current offset 20, end offset 30](/images/ui/ku-group-orders-lag.png "lab-orders while the consumer is paused")

> Kafka UI's *Consumer Lag* column is computed periodically and can lag behind reality; compare *end offset − current offset* as in the screenshot, or use the API / the consumer's `records-lag-max` metric.

## Exercises

1. Send 100 updates for `user-1` and wait for compaction. How many `user-1` records remain?
2. Why does a compacted topic **require** every record to have a key?
3. Write a script that alerts when a group's `totalLag` > 1000 for 3 consecutive checks.

```quiz
[
  {"q": "What does log compaction keep?", "options": ["The oldest record per key", "The latest record per key", "Every record for 7 days", "Only tombstones"], "answer": 1, "explain": "cleanup.policy=compact keeps the latest value."},
  {"q": "What is a tombstone?", "options": ["A failed record", "A record with a null value marking a key as deleted", "A transaction control record", "A record in the DLT"], "answer": 1, "explain": "After delete.retention.ms the tombstone is removed too."},
  {"q": "After compaction, what is the offset of user-1=TP.HCM?", "options": ["Renumbered to 0", "Still 2", "Renumbered to 1", "Undefined"], "answer": 1, "explain": "Compaction never renumbers offsets."},
  {"q": "Consumer lag = ?", "options": ["Number of consumers in the group", "End offset − committed offset", "Time to process one record", "Number of partitions"], "answer": 1, "explain": "The number of records the group has not processed."}
]
```
