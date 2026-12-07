---
objectives:
  - Use a Hash to store a multi-field object, update single fields and set per-field TTLs (Redis 7.4, case R02)
  - Use a List as a queue, a stack, a bounded "latest items" list and a reliable queue with LMOVE (case R03)
  - Use a Set for unique members and intersection/union/difference (case R04)
---

## Hash — multi-field objects

A Hash is a "record" of `field → value` under one key. Compared with a whole JSON object in a String, a Hash lets you **read/update individual fields** without rewriting the object, and `HINCRBY` on a field is atomic.

```bash
curl -X POST localhost:8080/api/redis/r02/hash
```

![R02 result: HSET/HGET/HMGET/HINCRBY/HSETNX/HDEL/HGETALL and HEXPIRE/HTTL on the otp field](/images/results/R02.png "R02 — Hash and per-field TTL")

- `HMGET ... name email phone` → `["An", "an@example.com", null]`: missing fields return `null`.
- `HSETNX name Bình` → `false` because `name` already exists.
- **Redis 7.4** adds **per-field** TTL: `HEXPIRE lab:hash:user:1 30 FIELDS 1 otp` → field `otp` disappears after 30 s while other fields stay. Before 7.4, an expiring OTP had to live in a separate key.

RedisInsight shows a *TTL* column per field (`otp` has a TTL, `name`/`points` show *No Limit*):

![RedisInsight: Hash lab:hash:user:1 with a per-field TTL column](/images/ui/ri-hash.png "RedisInsight — Hash with per-field TTL")

## List — queue, stack, "latest", reliable queue

A List is a doubly linked list: push/pop at either end is O(1).

| Pattern | Commands |
|---|---|
| Queue (FIFO) | `RPUSH` at the tail, `LPOP` at the head |
| Stack (LIFO) | `LPUSH` + `LPOP` |
| N latest items | `LPUSH` + `LTRIM 0 N-1` |
| Reliable queue | `LMOVE src processing` → when done `LREM processing` |
| Wait for work | `BLPOP key timeout` (blocks until an item arrives) |

```bash
curl -X POST localhost:8080/api/redis/r03/list
```

![R03 result: queue returns j1, stack returns c, recent keeps the 5 latest, LMOVE moves j2 to processing, BLPOP waits ~1018ms](/images/results/R03.png "R03 — List patterns")

- After 8 views the `recent` list keeps only the **5 latest** `xem-sp-8 … xem-sp-4` thanks to `LTRIM 0 4`.
- `LMOVE jobs processing` moves `j2` to an "in progress" list in **one atomic command**: if the worker dies mid-way, the job is still in `processing` and can be recovered — unlike `LPOP`, which loses it.
- `BLPOP lab:list:empty 1` blocks **~1018 ms** then returns `null` because the list is empty. That is why the whole R03 request takes about a second.

![RedisInsight: List lab:list:recent with 5 elements](/images/ui/ri-list.png "RedisInsight — List of the 5 latest items")

> Lists are fine for simple queues. For multiple consumer groups, acknowledgements and history, use **Redis Streams** (Pub/Sub vs Streams lesson) or Kafka.

## Set — unique members

```bash
curl -X POST localhost:8080/api/redis/r04/set
```

![R04 result: SADD drops duplicates, SINTER mutual friends dung/hoa, SDIFF suggests khanh, SPOP draws a winner](/images/results/R04.png "R04 — Sets and set operations")

- `SADD ... chi dung giang hoa chi` returns **4** — the repeated "chi" is dropped.
- `SINTER an binh` = **mutual friends** `{dung, hoa}`; `SDIFF binh an` = `{khanh}` → a *friend suggestion* for An.
- `SMISMEMBER` checks several members at once; `SRANDMEMBER` picks randomly without removing, `SPOP` picks randomly **and removes** (a prize draw).

![RedisInsight: Set lab:set:friends:binh](/images/ui/ri-set.png "RedisInsight — Bình's friends Set")

## Exercises

1. Design a shopping cart: one Hash `cart:{userId}` per user, field = productId, value = quantity. Write commands to add 2 products, increase one quantity and remove one product.
2. Simulate a reliable queue in `redis-cli`: `LMOVE` a job into `processing`, "pretend" the worker died, then write the command that puts the job back on the main queue.
3. With Sets `tag:redis` and `tag:kafka` holding article ids, which command returns articles with **both** tags? With **at least one**?

```quiz
[
  {"q": "What is the advantage of a Hash over a whole JSON object in a String?", "options": ["Faster for every operation", "Read/update single fields; atomic HINCRBY on one field", "Automatic indexing", "Uses no memory"], "answer": 1, "explain": "No need to rewrite the whole object to change one field."},
  {"q": "Which commands keep exactly the 5 latest items of a list?", "options": ["LPUSH + LTRIM 0 4", "RPUSH + LRANGE 0 4", "LPOP 5", "LREM 5"], "answer": 0, "explain": "LPUSH adds at the head, LTRIM cuts the tail."},
  {"q": "Why is LMOVE better than LPOP for a job queue?", "options": ["It is faster", "The job moves atomically to a processing list, so it is not lost if the worker dies", "Automatic retry", "It has a TTL"], "answer": 1, "explain": "This is the reliable-queue pattern."},
  {"q": "What does HEXPIRE (Redis 7.4) allow?", "options": ["A TTL for the whole hash", "A TTL for individual hash fields", "Deleting the hash immediately", "Renaming a field"], "answer": 1, "explain": "For example an otp field that expires inside a user hash."}
]
```
