---
objectives:
  - Summarise when to use Kafka, when to use Redis and when to combine them
  - Know the configuration and operations checklist for Kafka and Redis in production
  - Review the lab's 41 cases by problem area
---

## Choosing the tool

![Decision tree: need event history, many readers, replay → Kafka; need fast current values, counting, locks, limits → Redis; both → Kafka as the source of truth, Redis as the fast read view](/images/diagrams/choose-kafka-redis.svg "Kafka, Redis or both?")

| Question | Kafka | Redis |
|---|---|---|
| Keep "what happened" long-term, replayable? | ✅ | ⚠️ Streams, RAM-bound |
| Many systems consuming independently? | ✅ consumer groups | ⚠️ Streams groups / Pub/Sub |
| Answer "what is the current value" in < 1 ms? | ❌ | ✅ |
| Counting, ranking, unique counts, coordinates? | ⚠️ Kafka Streams | ✅ built-in data structures |
| Locks, rate limits, duplicate suppression? | ❌ | ✅ |
| Very high throughput, TBs of data? | ✅ | ❌ |

The three combined patterns we learned — **Kafka is the source of truth, Redis is the fast-read state**:

| Pattern | What Kafka does | What Redis does | Case |
|---|---|---|---|
| Idempotent consumer | Delivers events at-least-once | `SET NX` marker suppresses duplicates | C01 |
| Event-driven cache invalidation | Broadcasts `ProductChanged` to every instance | The cache gets evicted | C02 |
| Real-time analytics | Durable, replayable buffer | ZSET + HLL aggregates | C03 |

## Kafka checklist

**Producer**

- `acks=all`, `enable.idempotence=true` (default since Kafka 3.0), a sensible `delivery.timeout.ms`.
- Choose the **key** by the entity whose order matters (K02). No key, no ordering.
- Send asynchronously with a callback, log/measure errors (K03). No fire-and-forget for important data.
- Headers for trace id, event type, schema version (K04).

**Topics**

- Partition count = a group's parallelism cap; size it for target throughput up front, increasing later moves keys (K02).
- `replication.factor=3`, `min.insync.replicas=2` on a real cluster (the lab has only 1 broker).
- `cleanup.policy=compact` for state topics (K17); retention matching your replay needs (K14).

**Consumers**

- Treat duplicates as normal → **idempotent** (C01).
- An error handler with bounded attempts + **DLT**, non-retryable classification, `ErrorHandlingDeserializer` for poison pills (K08).
- Common transient errors without ordering needs → non-blocking retry topics (K09).
- Monitor **consumer lag** and alert on it (K16). Steadily growing lag = too few consumers or slow processing.
- Process in batches when writing to external systems (K06, C03).
- Exactly-once only within Kafka (K10); external effects need idempotency or an outbox.

## Redis checklist

**Data and memory**

- Every cache/temporary key has a **TTL**; add **jitter** against avalanches (R10).
- Set `maxmemory` and `maxmemory-policy` (`allkeys-lru` for a pure cache, `noeviction` if Redis holds data that must not be lost).
- Avoid **big keys** (Hashes/ZSETs with millions of members, multi-MB Strings) and **hot keys**; find them with `redis-cli --bigkeys`, `--hotkeys`.
- Pick the right structure: HLL / Bitmap save hundreds of times the memory (R06, R07).

**Commands and performance**

- **No** `KEYS *` or `FLUSHALL` in production — use `SCAN`, `UNLINK` (R20). Consider `rename-command` to block them.
- Batch commands with pipelines (R16); read–decide–write with Lua or WATCH (R15, R17).
- Keep Lua scripts short — while a script runs, all of Redis waits.
- Watch `SLOWLOG`, `INFO stats` (hit ratio = `keyspace_hits / (hits + misses)`) and latency (`--latency`).

**Reliability**

- Distributed locks: token + Lua unlock + TTL; for critical data add fencing tokens or DB constraints (R11).
- Pub/Sub and keyspace events can lose messages (R13, R18); important work belongs in Streams or Kafka (R14).
- Enable AOF (`appendfsync everysec`) or RDB depending on acceptable data loss; Sentinel or Cluster for HA.
- Decide explicitly between **fail-open / fail-closed** when Redis does not respond (rate limiting, caching).

## Reviewing the 41 cases

| Problem area | Cases |
|---|---|
| Send/receive, keys, partitions, headers | K01, K02, K03, K04, K18 |
| Consumer groups, batching | K05, K06 |
| Offsets, replay | K07, K14 |
| Errors, retries, DLT | K08, K09 |
| Transactions, exactly-once | K10 |
| Messaging patterns | K11, K12, K13 |
| Stream processing, compaction, admin | K15, K16, K17 |
| Redis data structures | R01–R08, R20 |
| Caching | R09, R10, R19 |
| Concurrency and atomicity | R11, R15, R16, R17 |
| Rate limiting | R12 |
| Messaging in Redis | R13, R14, R18 |
| Kafka + Redis | C01, C02, C03 |

Every case has a result image on the [Lab](/lab) page.

## Capstone project

Build an **event ticketing system** reusing the course patterns:

1. `POST /tickets/{event}/buy` — per-user rate limit (R12), atomic ticket decrement with Lua and duplicate-purchase blocking (R17).
2. Each successful purchase → a `TicketPurchased` event to Kafka, key = `eventId` (K02).
3. The payment service consumes with retry topics + DLT (K09) and an idempotent consumer (C01).
4. The stats service: best-selling events (ZSET) + unique buyers (HLL) (C03).
5. A ticket price change → `PriceChanged` → evict the event page cache on every instance (C02).
6. A dashboard tracking consumer lag (K16) and the cache hit ratio.

```quiz
[
  {"q": "In the course's combined patterns, what are the usual roles of Kafka and Redis?", "options": ["Redis is the source of truth, Kafka the cache", "Kafka is the source of truth (event log), Redis holds fast-read state", "Both are caches", "Kafka fully replaces Redis"], "answer": 1, "explain": "Kafka is durable and replayable; Redis answers fast."},
  {"q": "Which command should be avoided on a production Redis?", "options": ["SCAN", "UNLINK", "KEYS *", "EXPIRE"], "answer": 2, "explain": "KEYS walks the whole keyspace and blocks Redis."},
  {"q": "The most important indicator of whether a Kafka consumer keeps up?", "options": ["Number of topics", "Consumer lag", "Number of brokers", "Message size"], "answer": 1, "explain": "Steadily growing lag means the consumer is slower than the producer."},
  {"q": "'Count distinct daily users among tens of millions, ~1% error acceptable' — use?", "options": ["A Kafka topic", "A Redis Set", "A Redis HyperLogLog", "A Redis List"], "answer": 2, "explain": "An HLL is at most ~12 KB per key."}
]
```
