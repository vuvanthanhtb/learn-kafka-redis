---
objectives:
  - Count distinct items with HyperLogLog using a fixed ~12 KB and understand its error (case R06)
  - Use Bitmaps to track check-ins for millions of users in a few KB, counting and combining with BITCOUNT, BITOP (case R07)
  - Store coordinates, compute distances and search nearby places with Geo (case R08)
---

## HyperLogLog — approximate distinct counts

The problem: count **distinct visitors** per day. A Set is exact but memory grows with the number of members. HyperLogLog (HLL) uses a probabilistic structure of **at most ~12 KB**, with a standard error of ~**0.81%**, and HLLs can be **merged** (`PFMERGE`) without double counting.

```java
addRange("lab:hll:day1", 0, n * 3 / 4);      // visitors 0..14,999
addRange("lab:hll:day2", n / 4, n);          // visitors 5,000..19,999 → 50% overlap
hll.union("lab:hll:week", "lab:hll:day1", "lab:hll:day2");   // PFMERGE
```

```bash
curl -X POST 'localhost:8080/api/redis/r06/hyperloglog?unique=20000'
```

![R06 result: PFCOUNT day1 15098, day2 15054, week 20241 (1.21% error); HLL 14,392 bytes vs Set 1,193,336 bytes](/images/results/R06.png "R06 — HyperLogLog vs an exact Set")

- Day 1 really has 15,000 → HLL reports **15,098**; day 2: **15,054**; the week really has 20,000 distinct → **20,241**, an error of **1.21%** (within ±2 standard errors).
- `PFMERGE` does **not** add 15,098 + 15,054: it unions the two structures, so the 10,000 overlapping visitors are counted once.
- Memory: HLL **14,392 bytes** vs the exact Set **1,193,336 bytes** — ~83× smaller, and the HLL would not grow even with 20 million visitors.

RedisInsight shows an HLL key as a String (binary data starting with `HYLL`) — just as R20 reports `type = string`:

![RedisInsight: key lab:hll:week of type String holding HyperLogLog data](/images/ui/ri-hll.png "A HyperLogLog is really a special String")

## Bitmap — one bit per user

A Bitmap is a String manipulated bit by bit: bit number `userId` = 1 if the user checked in. 10,000 users need only 10,000 / 8 = **1,250 bytes**.

```bash
curl -X POST localhost:8080/api/redis/r07/bitmap
```

![R07 result: BITCOUNT d1 5892, d2 6000, d3 5952; AND of 3 days 2099; OR 9344; STRLEN 1250](/images/results/R07.png "R07 — 10,000 users checking in over 3 days")

- About 60% of users check in each day (5,892 / 6,000 / 5,952).
- `BITOP AND` over three days → **2,099** users checked in on **all 3 days** (≈ 0.6³ × 10,000 = 2,160, matching the probability).
- `BITOP OR` → **9,344** users checked in **at least once** (≈ 1 − 0.4³ = 93.6%).
- Note the convention: bit offset 0 is the **most significant bit** of the first byte. The lab builds the bitmap in Java and `SET`s it once instead of ~6,000 `SETBIT` calls.

## Geo — what's nearby

Geo stores (longitude, latitude) as a 52-bit geohash used as the score of a Sorted Set — which is why RedisInsight shows a Geo key as a ZSET.

```java
redis.opsForGeo().add(KEY, PLACES);                                    // GEOADD
redis.opsForGeo().distance(KEY, "Hồ Gươm", "Hồ Tây", Metrics.KILOMETERS); // GEODIST
redis.opsForGeo().search(KEY, GeoReference.fromCoordinate(lon, lat),
        new Distance(km, Metrics.KILOMETERS),
        GeoSearchCommandArgs.newGeoSearchArgs().includeDistance().includeCoordinates().sortAscending().limit(limit));
```

```bash
curl -X POST localhost:8080/api/redis/r08/geo
curl 'localhost:8080/api/redis/r08/geo/nearby?lon=105.85&lat=21.03&km=2'
```

![R08 result: GEODIST Hồ Gươm–Hồ Tây 4.78 km; GEOSEARCH 2 km around Hồ Gươm; nearby around (105.85, 21.03)](/images/results/R08.png "R08 — 8 places in Hanoi")

- Hồ Gươm (Hoan Kiem Lake) → Hồ Tây (West Lake): **4.78 km** as the crow flies.
- Within 2 km of Hồ Gươm: Nhà hát Lớn (Opera House) 0.74 km, Cầu Long Biên (Long Bien Bridge) 1.73 km, Văn Miếu (Temple of Literature) 1.74 km — Lăng Bác, Hồ Tây, Keangnam and Times City are outside.
- `GEOHASH` returns strings like `w7er8mdk4x0` — useful for map tiling.

![RedisInsight: key lab:geo:hanoi shown as a ZSET with geohash scores](/images/ui/ri-geo.png "RedisInsight — Geo is really a Sorted Set")

## Which structure?

| Need | Structure | Memory | Accuracy |
|---|---|---|---|
| Count distinct, no need to know who | HyperLogLog | ≤ 12 KB | ~99% |
| Know exactly who, dense integer ids | Bitmap | N/8 bytes | 100% |
| Know exactly who, sparse/string ids | Set | proportional to members | 100% |
| Location queries | Geo | like a ZSET | ~0.6 m |

## Exercises

1. Run R06 with `unique=1000000`. How does HLL memory change? The error?
2. With a Bitmap, how many bytes does the key take if a user id is 4 billion? When should you switch to a Set or an HLL?
3. Call `nearby` with the coordinates of a place you know in Hanoi and `km=5`.

```quiz
[
  {"q": "Which problem is HyperLogLog best for?", "options": ["Exact list of users who bought something", "Approximate count of distinct visitors with fixed memory", "Leaderboards", "Job queues"], "answer": 1, "explain": "HLL only returns a count, it cannot list members."},
  {"q": "Why does PFMERGE day1 day2 give ~20,000 rather than ~30,000?", "options": ["Because of the error", "The two HLLs are unioned, so visitors present on both days count once", "day2 was overwritten", "PFMERGE halves the result"], "answer": 1, "explain": "The two days overlap by 10,000 visitors."},
  {"q": "BITOP AND over 3 days' bitmaps followed by BITCOUNT tells you?", "options": ["Users who checked in at least once", "Users who checked in on all 3 days", "Total check-ins", "Bytes in the bitmap"], "answer": 1, "explain": "AND keeps a bit only if it is 1 on all three days."},
  {"q": "What structure does Redis use under the hood for Geo data?", "options": ["Hash", "List", "Sorted Set with geohash scores", "Stream"], "answer": 2, "explain": "So ZRANGE and ZREM work on a Geo key."}
]
```
