---
objectives:
  - Recognise the three classic cache failures: penetration, avalanche, breakdown (stampede)
  - Hand-write cache-aside with negative caching, jittered TTLs and a SET NX mutex across instances (case R10)
  - Know when to write it yourself instead of using @Cacheable
---

## Three cache failures

| Failure | Description | Countermeasure in R10 |
|---|---|---|
| **Penetration** | Repeated queries for ids that **don't exist** → always a miss → always hits the DB (often bots/attacks) | **Negative caching**: cache the "not found" result too (marker `__NULL__`) with a short TTL |
| **Avalanche** | Many keys **expire at the same time** (loaded together at startup, same TTL) → DB overload | **TTL + random jitter**: 300 s + 0…59 s |
| **Breakdown / stampede** | One **very hot** key expires → hundreds of requests miss and load the DB together | **Mutex** `SET key:loading NX EX 5`: only one request loads, the rest wait and then read the cache |

`@Cacheable(sync = true)` only locks **within one JVM**; with 10 instances you still get 10 requests to the DB. A Redis mutex works **across all instances**.

## Lab code

```java
public Map<String, Object> get(long id) throws InterruptedException {
    String key = "lab:aside:product:" + id;
    for (int attempt = 0; attempt < 50; attempt++) {
        Object cached = redis.opsForValue().get(key);
        if (NULL_MARKER.equals(cached)) { /* NEGATIVE HIT */ break; }
        if (cached instanceof Product p) { /* HIT */ break; }

        String lock = key + ":loading";                                     // miss → grab the mutex
        if (Boolean.TRUE.equals(redis.opsForValue().setIfAbsent(lock, "1", Duration.ofSeconds(5)))) {
            try {
                Product p = repository.findById(id);
                if (p == null) redis.opsForValue().set(key, NULL_MARKER, Duration.ofSeconds(30));
                else {
                    long jitter = ThreadLocalRandom.current().nextLong(0, 60);
                    redis.opsForValue().set(key, p, Duration.ofSeconds(300 + jitter));
                }
            } finally { redis.delete(lock); }
            break;
        }
        Thread.sleep(50);                                                   // someone else is loading → wait
    }
    ...
}
```

## Run the lab

```bash
curl -X DELETE 'localhost:8080/api/redis/r20/keys?pattern=lab:aside:*'
curl localhost:8080/api/redis/r10/cache-aside/2       # MISS
curl localhost:8080/api/redis/r10/cache-aside/2       # HIT
curl localhost:8080/api/redis/r10/cache-aside/404     # MISS, id does not exist
curl localhost:8080/api/redis/r10/cache-aside/404     # NEGATIVE HIT
```

![R10 result: id 2 MISS 502ms ttl 353 → HIT 0ms; id 404 MISS 501ms ttl 30 → NEGATIVE HIT 2ms](/images/results/R10.png "R10 — HIT, MISS and negative caching")

- Id 2: `MISS → nạp từ DB` ("loaded from DB") 502 ms, `ttlSeconds = 353` = 300 + jitter **53** s. Run it again and you get a different number in 300–359.
- Id 2 second time: `HIT`, 0 ms.
- Id 404: the first call still asks the DB (501 ms), gets `null` → caches the marker with a **30 s TTL**.
- Id 404 second time: `NEGATIVE HIT` ("known not to exist") 2 ms — the DB is not asked again. An attacker sending thousands of id-404 requests hits the DB only **once every 30 seconds**.

## Trying a stampede

```bash
curl -s -X DELETE 'localhost:8080/api/redis/r20/keys?pattern=lab:aside:*' >/dev/null
seq 1 20 | xargs -P 20 -I{} curl -s localhost:8080/api/redis/r10/cache-aside/5 | grep -o '"source":"[^"]*"' | sort | uniq -c
```

Result on the lab:

```text
     19 "source":"HIT sau khi chờ request khác nạp"
      1 "source":"MISS → nạp từ DB"
```

20 simultaneous requests, but the DB is **asked only once**; the other 19 waited (50 ms each round) and then read from the cache ("HIT after waiting for another request to load").

## Advanced options

- **Refresh-ahead**: when < 10% of the TTL remains, a background thread reloads before expiry → a hot key never misses.
- **Two-level cache**: Caffeine (in-JVM, microseconds) in front of Redis; use Pub/Sub or Kafka to invalidate the local level.
- **Bloom filter** (RedisBloom) in front of the DB: stops penetration with random, never-repeating ids.

## Exercises

1. Lower the mutex TTL to 100 ms while the DB takes 500 ms. Rerun the stampede: what happens and why?
2. Why should the negative cache's TTL be much shorter than the normal cache's?
3. Add refresh-ahead: if `TTL < 30s` on a HIT, reload asynchronously.

```quiz
[
  {"q": "Negative caching fights which failure?", "options": ["Avalanche", "Penetration — repeated queries for non-existent ids", "Stampede", "Losing the Redis connection"], "answer": 1, "explain": "Cache the empty result so the DB is not asked repeatedly."},
  {"q": "Why add jitter to the TTL?", "options": ["To save RAM", "So keys don't all expire together and overload the DB (avalanche)", "To make Redis faster", "To encrypt data"], "answer": 1, "explain": "300 + random(0..59) seconds."},
  {"q": "How does the SET NX mutex in R10 differ from @Cacheable(sync=true)?", "options": ["No difference", "It works across multiple application instances", "10× faster", "No TTL needed"], "answer": 1, "explain": "sync=true only locks within one JVM."},
  {"q": "Why does the mutex need a TTL (EX 5)?", "options": ["So Redis removes it if the holding instance dies", "For speed", "Required by the syntax", "To count requests"], "answer": 0, "explain": "Without a TTL a dead instance leaves the lock forever → every request waits forever."}
]
```
