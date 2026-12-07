---
objectives:
  - Understand the cache-aside pattern and why caching cuts latency and database load
  - Use @Cacheable, @CachePut, @CacheEvict and @Caching with RedisCacheManager (case R09)
  - Configure per-cache TTLs, key prefixes and JSON serializers
  - Recognise the cache consistency problem when data changes
---

## Cache-aside in one picture

![Cache-aside: read Redis first; on a miss read the DB and write Redis with a TTL; on a DB write evict/overwrite the cache](/images/diagrams/redis-cache-aside.svg "The cache-aside pattern")

1. Read the cache. **HIT** → return immediately (≈ 1 ms).
2. **MISS** → read the DB (slow), write the result to the cache with a TTL, return it.
3. When data changes → **evict** or **overwrite** the cache entry.

Spring Cache wraps this pattern in annotations; Redis is the shared store for every instance of the application.

## Lab configuration

```java
@Bean
RedisCacheManagerBuilderCustomizer cacheCustomizer(GenericJacksonJsonRedisSerializer json) {
    RedisCacheConfiguration defaults = RedisCacheConfiguration.defaultCacheConfig()
            .entryTtl(Duration.ofMinutes(5))                 // default TTL
            .prefixCacheNameWith("lab:cache:")               // key: lab:cache:products::1
            .serializeValuesWith(SerializationPair.fromSerializer(json));
    return builder -> builder
            .cacheDefaults(defaults)
            .withCacheConfiguration("products", defaults.entryTtl(Duration.ofMinutes(10))
                    .serializeValuesWith(SerializationPair.fromSerializer(new JacksonJsonRedisSerializer<>(Product.class))))
            .withCacheConfiguration("product-search", defaults.entryTtl(Duration.ofSeconds(30)) ...)
            .enableStatistics();
}
```

`ProductRepository` simulates a slow DB: every query `sleep`s 500 ms and increments `totalDbQueries`.

```java
@Cacheable(cacheNames = "products", key = "#id", unless = "#result == null")
public Product find(long id) { return repository.findById(id); }

@Cacheable(cacheNames = "product-search", key = "#keyword.toLowerCase()", sync = true)
public List<Product> search(String keyword) { return repository.search(keyword); }

@Caching(put   = @CachePut(cacheNames = "products", key = "#id"),
         evict = @CacheEvict(cacheNames = "product-search", allEntries = true))
public Product updatePrice(long id, BigDecimal price) { return repository.updatePrice(id, price); }
```

- `unless = "#result == null"` — do not cache empty results.
- `sync = true` — when many requests miss at once **in one JVM**, only one calls the DB (local *cache stampede* protection).
- `@CachePut` — always runs the method and **overwrites** the cache with the new result (write-through). Paired with `@CacheEvict(allEntries)` on the search cache, since old search results may contain the old price.

## Run the lab

```bash
curl -X DELETE localhost:8080/api/redis/r09/products/cache
curl localhost:8080/api/redis/r09/products/1                       # MISS
curl localhost:8080/api/redis/r09/products/1                       # HIT
curl -X PUT 'localhost:8080/api/redis/r09/products/1/price?price=99000'
curl localhost:8080/api/redis/r09/products/1                       # HIT with the new price
curl 'localhost:8080/api/redis/r09/products?keyword=bún'           # MISS
curl 'localhost:8080/api/redis/r09/products?keyword=bún'           # HIT
```

![R09 result: MISS 505ms → HIT 1ms; PUT price 99000 overwrites the cache; HIT new price 0ms; search 'bún' MISS 505ms → HIT 0ms; totalDbQueries 1→2→3](/images/results/R09.png "R09 — HIT/MISS latency and DB query count")

| Step | Source | Time | `totalDbQueries` |
|---|---|---|---|
| GET 1, 1st | DATABASE (miss) | 505 ms | 1 |
| GET 1, 2nd | REDIS (hit) | 1 ms | 1 |
| PUT price 99000 | DB + `@CachePut` | 501 ms | 2 |
| GET 1, 3rd | REDIS (hit), **price 99000** | 0 ms | 2 |
| search "bún", 1st | DATABASE (miss) | 505 ms | 3 |
| search "bún", 2nd | REDIS (hit) | 0 ms | 3 |

After the `PUT`, the next read is a **HIT with the new price** — thanks to `@CachePut`, users never see the old price and never pay another 500 ms to reload it.

RedisInsight shows key `lab:cache:products::1` as JSON **without `@class`** (the `products` cache uses a typed serializer) and a TTL of ~600 seconds:

![RedisInsight: key lab:cache:products::1 as JSON with a TTL](/images/ui/ri-cache-product.png "RedisInsight — a Spring Cache entry")

## Common pitfalls

- **Self-invocation**: calling `this.find(id)` from inside the same class **bypasses** the cache (annotations work through a proxy).
- **Mutable cached objects**: modifying an object taken from a local cache does not affect Redis but is confusing — use immutable `record`s as the lab does.
- **Several services modifying data**: `@CachePut` only runs in the service that did the update. Another service writing the DB directly → stale cache until the TTL expires. Solution: publish change events through Kafka and evict the cache everywhere (lesson **C02**).

## Exercises

1. Call `GET /actuator/metrics/cache.gets?tag=cache:products&tag=result:hit` after a few reads to see hit/miss statistics.
2. Write a `@CacheEvict` endpoint by id and check that the key disappears in RedisInsight.
3. Fire 10 parallel `GET /products?keyword=phở` requests with an empty cache (`xargs -P 10`). How much does `totalDbQueries` grow? Remove `sync = true` and try again.

```quiz
[
  {"q": "How does @CachePut differ from @Cacheable?", "options": ["@CachePut never runs the method", "@CachePut always runs the method and overwrites the cache with the result", "@CachePut deletes the cache", "No difference"], "answer": 1, "explain": "@Cacheable skips the method on a HIT; @CachePut always runs it."},
  {"q": "What does sync=true in @Cacheable protect against?", "options": ["Losing Redis data", "Many simultaneous misses hitting the DB (stampede) within one JVM", "Serializer errors", "Long keys"], "answer": 1, "explain": "Only within one JVM; multiple instances need a Redis mutex (lesson R10)."},
  {"q": "Does calling this.find(id) inside ProductService use the cache?", "options": ["Yes", "No, internal calls bypass the AOP proxy", "Only with sync=true", "Only the first time"], "answer": 1, "explain": "Cache annotations work through the Spring proxy."},
  {"q": "What is the Redis key of the products cache entry for id=1 in the lab?", "options": ["products:1", "lab:cache:products::1", "cache:1", "lab:products:1"], "answer": 1, "explain": "prefixCacheNameWith(\"lab:cache:\") + cache name + :: + key."}
]
```
