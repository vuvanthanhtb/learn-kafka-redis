---
objectives:
  - Build a real-time analytics pipeline: Kafka ingests events, Redis holds the aggregates (case C03)
  - Combine a batch listener with a Redis pipeline to write hundreds of events in one round-trip
  - Use a Sorted Set for the most-viewed pages and HyperLogLog for unique visitors
---

## Architecture

![Browser sends page views → Kafka lab.pageviews (3 partitions, key = page) → batch listener → Redis pipeline: ZINCRBY trending + PFADD uv:page → trending API](/images/diagrams/combo-analytics.svg "Real-time analytics with Kafka + Redis")

- **Kafka** is the durable buffer: it absorbs traffic spikes and can replay when you need to recompute.
- **Redis** holds **ready-to-read aggregates**: dashboards query them in < 1 ms.
- Views per page: **Sorted Set** `lab:analytics:pageviews` (`ZINCRBY`). Unique visitors per page: **HyperLogLog** `lab:analytics:uv:{page}` (`PFADD`), ~12 KB per page even with millions of visitors.

## Lab code

```java
// Producer: 1,000 page views, page picked by weight {/home 40, /products 25, /cart 15, /checkout 8, /blog 8, /about 4}
kafka.send(PAGEVIEWS, view.page(), view);

// Consumer: receive the whole batch, write Redis with ONE pipeline
@KafkaListener(id = "c03-analytics", topics = PAGEVIEWS, groupId = "lab-analytics", batch = "true")
public void onBatch(List<PageView> views) {
    redis.executePipelined((RedisCallback<Object>) c -> {
        for (PageView v : views) {
            c.zSetCommands().zIncrBy(TRENDING_BYTES, 1, v.page().getBytes(UTF_8));
            c.hyperLogLogCommands().pfAdd(("lab:analytics:uv:" + v.page()).getBytes(UTF_8), v.visitorId().getBytes(UTF_8));
        }
        return null;
    });
}

// API: top pages + unique visitors
redis.opsForZSet().reverseRangeWithScores(TRENDING, 0, top - 1);   // ZREVRANGE ... WITHSCORES
redis.opsForHyperLogLog().size("lab:analytics:uv:" + page);        // PFCOUNT
```

## Run the lab

```bash
curl -X POST 'localhost:8080/api/combo/c03/pageviews?count=1000&visitors=200'
sleep 2
curl 'localhost:8080/api/combo/c03/trending?top=6'
curl 'localhost:8080/api/logs?channel=combo.c03'
```

![C03 result: 1000 page views; batches of 321, 500, 179 written by pipeline; trending /home 412 views 175 visitors, /products 211/131, /cart 165/107, /blog 96/79, /checkout 85/72, /about 31/29](/images/results/C03.png "C03 — most-viewed pages and unique visitors")

| Page | Views | Unique visitors |
|---|---|---|
| /home | 412 | 175 |
| /products | 211 | 131 |
| /cart | 165 | 107 |
| /blog | 96 | 79 |
| /checkout | 85 | 72 |
| /about | 31 | 29 |

- Total views = **1,000**, exactly the number of events sent — nothing lost, nothing duplicated.
- The distribution follows the weights (40% → 412, 25% → 211…).
- Unique visitors never exceed 200 (the visitor pool) — 175 of the 200 visited `/home`.
- The 1,000 events reached the listener as **3 batches: 321, 500, 179** (`ghi lô N page view vào Redis bằng 1 pipeline` = "wrote a batch of N page views to Redis in 1 pipeline"; default `max.poll.records = 500`). Each batch costs just **one round-trip** to Redis for ~1,000 commands (2 per event) — see the pipeline speedup in lesson R16.

![RedisInsight: Sorted Set lab:analytics:pageviews with /home 412, /products 211, /cart 165, /blog 96, /checkout 85, /about 31](/images/ui/ri-analytics.png "lab:analytics:pageviews in RedisInsight")

![Kafka UI: topic lab.pageviews keyed by page path; /home, /checkout in partition 0, /cart, /products, /blog in partition 2](/images/ui/ku-pageviews.png "lab.pageviews — keyed by page path")

## Exactly-once for aggregates?

`ZINCRBY` is **not idempotent**: if the consumer crashes after writing Redis but before committing the offset, the batch is reprocessed → over-counting. For analytics a small error is usually acceptable. When you need precision:

- Store **each partition's processed offset** in Redis **in the same `MULTI/EXEC`** as the increments; on startup `seek` to that offset (bypassing Kafka's committed offset).
- Or count with **Kafka Streams** (exactly-once within Kafka, lesson K15) and sync the results to Redis with `SET` (idempotent).

`PFADD`, on the other hand, is **naturally idempotent** — adding the same visitor again changes nothing.

## Going further

- **Over time**: per-hour/day keys (`lab:analytics:pageviews:2026-12-07`) with `EXPIRE`; weekly totals with `ZUNIONSTORE` and `PFMERGE`.
- **Multiple instances**: increase the partitions of `lab.pageviews`, each instance takes a share; `ZINCRBY`/`PFADD` accumulate safely in Redis.

## Exercises

1. Send another 5,000 page views with `visitors=10000`. How does `/home`'s unique-visitor count change? Roughly what is the HLL error?
2. Add per-minute keys `lab:analytics:pv:{yyyyMMddHHmm}` and write an API returning a chart of the last 10 minutes.
3. Implement storing offsets in Redis within the same `MULTI/EXEC` for exact counts.

```quiz
[
  {"q": "Why does C03 combine a batch listener with a Redis pipeline?", "options": ["To keep ordering", "To write a whole batch of events to Redis in one network round-trip", "To use Kafka transactions", "To reduce partitions"], "answer": 1, "explain": "Hundreds of commands in a single send."},
  {"q": "Which structure counts unique visitors per page with fixed memory?", "options": ["List", "HyperLogLog", "Hash", "Stream"], "answer": 1, "explain": "PFADD / PFCOUNT, ~12 KB per key."},
  {"q": "Why did 1,000 events arrive as batches of 321, 500, 179?", "options": ["Completely random", "Each poll returns at most max.poll.records = 500 records", "The 3 partitions have those sizes", "A Redis limit"], "answer": 1, "explain": "Batch size depends on available data and the 500 cap."},
  {"q": "Which command is NOT idempotent if a batch is reprocessed?", "options": ["PFADD", "ZINCRBY", "SET", "SADD"], "answer": 1, "explain": "ZINCRBY accumulates; reprocessing over-counts."}
]
```
