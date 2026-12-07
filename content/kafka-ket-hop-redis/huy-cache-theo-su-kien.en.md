---
objectives:
  - Understand the stale-cache problem when several services share the same data
  - Publish change events to Kafka and evict the Redis cache on the consuming side (case C02)
  - Know why each instance uses its own group id and auto.offset.reset=latest for this broadcast pattern
---

## The problem

In the Spring Cache lesson (R09), `@CachePut` updates the cache **in the service that wrote the DB**. In reality:

- A product price can be changed by **another service** (back-office, an ERP sync job) that never goes through `@CachePut`.
- Each instance may have a **local cache** (Caffeine) that Redis knows nothing about.

Result: users see the old price until the cache entry expires (10 minutes). Solution: **the writer publishes a "changed" event**, and everyone holding a cache **listens and evicts**.

![Admin updates a price → writes the DB → sends ProductChanged to Kafka → the listener evicts products::3 in Redis → the next GET misses and loads the new price](/images/diagrams/combo-cache-invalidation.svg "Event-driven cache invalidation")

## Case C02

The writer **only** updates the DB and sends the event, **without** touching the cache:

```java
public Map<String, Object> updatePrice(long id, BigDecimal price) throws Exception {
    var product = repository.updatePrice(id, price);                         // DB only
    kafka.send(PRODUCT_CHANGED, String.valueOf(id), new ProductChanged(id, "price=" + price)).get();
    ...
}
```

The cache holder listens and evicts:

```java
@KafkaListener(id = "c02-cache-invalidation", topics = PRODUCT_CHANGED,
        groupId = "lab-cache-invalidation-#{T(java.util.UUID).randomUUID()}",   // one group per instance
        properties = "auto.offset.reset=latest")                                  // only new changes matter
public void onChanged(ProductChanged event) {
    cacheManager.getCache("products").evict(event.productId());
    cacheManager.getCache("product-search").clear();
}
```

- **A random group id** per instance → every instance receives **every** event (broadcast, lesson K05). With a shared group, only one instance would evict its local cache.
- `auto.offset.reset=latest` → a newly started instance does not need to replay the change history (its cache starts empty anyway).

## Run the lab

```bash
curl localhost:8080/api/redis/r09/products/3                                  # MISS 500ms → loads the cache
curl localhost:8080/api/redis/r09/products/3                                  # HIT 0ms
curl -X PUT 'localhost:8080/api/combo/c02/products/3/price?price=12345'       # price change via "another service"
sleep 1
curl localhost:8080/api/redis/r09/products/3                                  # MISS → new price 12345
curl 'localhost:8080/api/logs?channel=combo.c02'
```

![C02 result: Phở bò 30000 MISS 500ms → HIT 0ms; PUT price 12345 sends an event; the listener evicts products::3; the next GET MISSes in 501ms with price 12345](/images/results/C02.png "C02 — the cache is evicted as soon as the price changes")

| Step | Source | Price | Time |
|---|---|---|---|
| GET 1st | DATABASE (miss) | 30,000 | 500 ms |
| GET 2nd | REDIS (hit) | 30,000 | 0 ms |
| PUT via C02 | DB + Kafka event | → 12,345 | — |
| *listener* | `evict products::3 (price=12345)` | | |
| GET 3rd | DATABASE (miss) | **12,345** | 501 ms |

Without C02, the third GET would be a HIT with the **old price 30,000** for up to 10 minutes.

## Real-world design

- **Evict rather than update (put)** in the listener: simpler and safer when events arrive out of order — the next read always fetches the latest data from the DB.
- **Keep the TTL** as a safety net: if an event is lost (listener failure), stale data only lives until the TTL expires.
- To avoid losing events when the DB commits but the Kafka send fails: use a **Transactional Outbox** (write the event to an outbox table in the same DB transaction, then Debezium/CDC pushes it to Kafka) or CDC straight from the binlog.
- There is a **small race**: a request reads the DB (old price) → the eviction happens → that request writes the old price into the cache. Mitigate with *delayed double delete* (evict again after a few hundred ms) or versions in the cache.

## Exercises

1. Run two app instances (ports 8080 and 8090). Update the price via instance 1 and check that instance 2's cache is evicted too (hint: add a Caffeine local cache to see it clearly).
2. Switch the listener to a fixed shared `groupId` and repeat exercise 1. What happens?
3. Sketch an `outbox` table and a job that pushes its events to Kafka.

```quiz
[
  {"q": "Why does the C02 listener use a random group id per instance?", "options": ["For load sharing", "So every instance receives every event and evicts its own cache", "To read from the beginning", "Kafka requires it"], "answer": 1, "explain": "Different groups = broadcast."},
  {"q": "What does auto.offset.reset=latest mean in C02?", "options": ["Replay the whole history", "A new instance only receives changes from its startup onwards", "Never commit offsets", "Ignore all events"], "answer": 1, "explain": "A new instance's cache is empty, so history is not needed."},
  {"q": "Why keep a TTL even with event-driven eviction?", "options": ["Not needed", "As a safety net in case an event is lost", "To make Kafka faster", "To save CPU"], "answer": 1, "explain": "Stale data only lives until the TTL expires."},
  {"q": "What does the Transactional Outbox solve?", "options": ["Cache stampede", "The DB commit succeeds but the Kafka send fails (or vice versa)", "Lost partition ordering", "Rate limiting"], "answer": 1, "explain": "Write the event in the DB transaction, then push it to Kafka."}
]
```
