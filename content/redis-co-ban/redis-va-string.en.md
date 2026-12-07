---
objectives:
  - Understand what Redis is and why it is fast (RAM, single-threaded command execution, optimised data structures)
  - Master Strings: SET/GET, TTL, NX/XX, INCR, MSET/MGET, GETEX/GETDEL and storing objects as JSON (case R01)
  - Name keys consistently and list/delete keys safely with SCAN + UNLINK instead of KEYS + DEL (case R20)
---

## Redis on one page

Redis is an in-memory **key → value** store. Values are not just strings but **data structures**: String, Hash, List, Set, Sorted Set, Stream, plus HyperLogLog, Bitmap and Geo.

![The nine Redis data types used in the lab and typical uses](/images/diagrams/redis-datatypes.svg "Redis data types in the lab")

Why is it fast?

- Data lives in RAM; most commands are O(1) or O(log N).
- **Commands execute on a single thread** → no locks needed; every single command is **atomic**. (Redis 6+ uses extra threads for network I/O, but commands still run one at a time.)
- Optional durability: RDB snapshots and/or the AOF log (the lab enables `--appendonly yes`).

Lab key convention: `lab:<group>:<entity>:<id>`, e.g. `lab:str:counter`, `lab:hash:user:1`. The `:` separators let RedisInsight show a tree and make `SCAN MATCH lab:str:*` easy.

## Case R01 — Strings

```java
ops.set("lab:str:greeting", "xin chào", Duration.ofSeconds(60));          // SET ... EX 60
ops.setIfAbsent("lab:str:lock", "A", Duration.ofSeconds(30));            // SET ... NX EX 30
ops.setIfPresent("lab:str:missing", "X");                                 // SET ... XX
ops.increment("lab:str:counter");                                         // INCR
ops.getAndExpire("lab:str:a", Duration.ofSeconds(10));                    // GETEX ... EX 10
ops.getAndDelete("lab:str:b");                                            // GETDEL
json.opsForValue().set("lab:str:product:99", product, Duration.ofMinutes(5)); // JSON with @class
```

```bash
curl -X POST localhost:8080/api/redis/r01/strings
```

![R01 result: trace of each SET/GET/TTL/NX/XX/INCR/MGET/GETEX/GETDEL command and a JSON object](/images/results/R01.png "R01 — each row is an equivalent Redis command and its result")

Reading the trace:

- `APPEND ' Redis'` returns **15** — length counts UTF-8 **bytes**: the "à" in "xin chào" takes 2 bytes.
- `SET lab:str:lock A NX` → `true`; the second time with `B` → `false`. This is the basis of **distributed locks** and **duplicate suppression** (lessons R11, C01).
- `SET ... XX` on a missing key → `false` (only writes if the key exists).
- `INCR/INCRBY/DECR/INCRBYFLOAT` → 1, 11, 10, 10.5: atomic counters, no read–modify–write.
- `MGET` returns `null` for missing keys; `GETDEL` reads then deletes, so `EXISTS` afterwards is `false`.
- The `Product` object is stored as JSON **with `@class`** (`GenericJacksonJsonRedisSerializer` with default typing), so it reads back as the right Java type. The lab only allows trusted packages (`allowIfSubType("com.lab.kafkaredis.")`) to avoid deserialization vulnerabilities.

In RedisInsight, key `lab:str:product:99` shows the JSON and remaining TTL:

![RedisInsight: String lab:str:product:99 containing JSON with @class and a TTL](/images/ui/ri-string-json.png "RedisInsight — a String holding JSON")

## Case R20 — SCAN instead of KEYS, UNLINK instead of DEL

`KEYS lab:*` walks the **entire** keyspace in one O(N) command — with millions of keys Redis blocks for seconds and every other client waits. `SCAN` returns results in **batches** with a cursor, each call doing a little work.

```java
try (Cursor<String> cursor = redis.scan(ScanOptions.scanOptions().match(pattern).count(200).build())) {
    while (cursor.hasNext() && out.size() < limit) { ... redis.type(key) ... redis.getExpire(key) ... }
}
// delete: collect 500 keys per batch, then UNLINK (memory is freed on a background thread)
Long n = redis.unlink(keys);
```

```bash
curl 'localhost:8080/api/redis/r20/keys?pattern=lab:str:*'
curl 'localhost:8080/api/redis/r20/keys?pattern=lab:hll:*'
curl -X DELETE 'localhost:8080/api/redis/r20/keys?pattern=lab:bitmap:*'
```

![R20 result: lab:str:* and lab:hll:* keys with type and ttl; 5 lab:bitmap:* keys deleted](/images/results/R20.png "R20 — SCAN with TYPE/TTL and batched UNLINK")

- `ttl = -1` means the key **has no expiry**; `ttl = 29` means 29 seconds left; (`-2` would mean the key does not exist).
- `lab:hll:*` has type `string` — a HyperLogLog is actually stored as a special String.
- The lab rejects patterns that do not start with `lab:` — a safety rail every bulk-delete tool should have.

## Exercises

1. With `redis-cli -p 6380`, retype the first 5 commands of R01 and compare with the trace. Try `OBJECT ENCODING lab:str:counter` before and after `INCRBYFLOAT`.
2. Create 100,000 keys with `redis-cli -p 6380 DEBUG POPULATE 100000 lab:pop`, then compare the time of `KEYS lab:pop:*` with `SCAN 0 MATCH lab:pop:* COUNT 1000`. Clean up with the R20 API.
3. Why must `SET key value NX EX 30` be **one command** instead of `SETNX` followed by `EXPIRE`?

```quiz
[
  {"q": "Why is every single Redis command atomic?", "options": ["Redis wraps each command in a transaction", "Commands are executed one at a time on a single thread", "Redis writes to disk before replying", "There is a global lock on the client"], "answer": 1, "explain": "The single-threaded event loop runs commands sequentially."},
  {"q": "SET k v NX returns false. What does that mean?", "options": ["Redis failed", "The key already exists, so nothing was written", "The key does not exist", "The TTL expired"], "answer": 1, "explain": "NX = only set if not exists."},
  {"q": "Why avoid KEYS in production?", "options": ["KEYS returns wrong results", "KEYS is O(N) and blocks Redis while it runs", "KEYS deletes keys", "KEYS needs admin rights"], "answer": 1, "explain": "Use batched SCAN instead."},
  {"q": "TTL returns -1. What does that mean?", "options": ["The key does not exist", "The key exists but has no expiry", "The key just expired", "Error"], "answer": 1, "explain": "-2 means the key does not exist."}
]
```
