---
objectives:
  - Compare three rate-limiting algorithms: fixed window, sliding window log, token bucket
  - Implement all three on Redis: INCR + EXPIRE, Sorted Set + Lua, Hash + Lua (case R12)
  - Read the OK/429 timeline and understand why a token bucket "refills" over time
---

## Three algorithms

![Fixed window counts per time slot; sliding window keeps a log of timestamps in a ZSET; token bucket refills tokens steadily](/images/diagrams/redis-rate-limit.svg "Three ways to limit rate")

| Algorithm | Redis structure | Pros | Cons |
|---|---|---|---|
| **Fixed window** | String `INCR` + `EXPIRE`, key per time slot | Simple, cheapest | Window edges: up to **2× the limit** can slip through around a boundary |
| **Sliding window log** | Sorted Set: score = request time | Exact | Memory grows with requests in the window |
| **Token bucket** | Hash `{tokens, ts}` | Allows short bursts, steady average rate | Slightly more complex |

### Fixed window

```java
long window = now / 1000 / windowSeconds;                     // time-slot number
String key = "lab:rl:fixed:" + user + ":" + window;
Long count = redis.opsForValue().increment(key);              // INCR
if (count == 1) redis.expire(key, Duration.ofSeconds(windowSeconds));
allowed = count <= limit;
```

### Sliding window log (Lua)

```lua
redis.call('ZREMRANGEBYSCORE', KEYS[1], 0, now - window)     -- drop requests outside the window
local count = redis.call('ZCARD', KEYS[1])
if count < limit then
  redis.call('ZADD', KEYS[1], now, ARGV[4])                  -- record the request (unique member)
  redis.call('PEXPIRE', KEYS[1], window)
  return {1, limit - count - 1}
end
return {0, 0}
```

### Token bucket (Lua)

```lua
local data = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(data[1]) or capacity
local ts = tonumber(data[2]) or now
tokens = math.min(capacity, tokens + (now - ts) / 1000 * rate)   -- refill for the elapsed time
local allowed = 0
if tokens >= 1 then tokens = tokens - 1; allowed = 1 end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now)
```

Both scripts run **atomically** on Redis: no two requests read the same stale state — something you cannot guarantee with several commands from Java.

## Run the lab

```bash
for a in fixed sliding bucket; do
  curl -s -X POST "localhost:8080/api/redis/r12/rate-limit/$a/burst?requests=12&limit=5&windowSeconds=10"; echo
done
curl -X POST 'localhost:8080/api/redis/r12/rate-limit/bucket/burst?requests=12&limit=5&windowSeconds=10&gapMs=1000'
for i in 1 2 3; do curl -s -w ' HTTP %{http_code}\n' 'localhost:8080/api/redis/r12/rate-limit/sliding/alice?limit=2'; done
```

![R12 result: burst of 12 requests, limit 5/10s: all three algorithms 5 OK, 7×429; token bucket 1s apart: 10 OK, 2×429; alice limit 2: OK, OK, 429](/images/results/R12.png "R12 — OK/429 timeline of each algorithm")

- **Tight burst** (12 back-to-back requests, limit 5/10 s): all three algorithms give **5 OK, 7 × 429**. Differences only show over time.
- **Token bucket, one request per second**: the bucket refills `5/10 = 0.5` tokens per second. 5 initial tokens + ~4.5 refilled over 11 seconds → **10 OK**, only requests 10 and 12 get 429. Fixed/sliding windows at the same pace would allow fewer.
- **Single endpoint** (`alice`, limit 2): OK (`remaining 1`) → OK (`remaining 0`) → **HTTP 429**. This is the shape used as a filter in front of a real API.

In RedisInsight, the token-bucket state is a small Hash `{tokens, ts}` with a TTL:

![RedisInsight: Hash lab:rl:bucket:burst-… with tokens ≈ 2.0 and ts](/images/ui/ri-token-bucket.png "The token bucket stores remaining tokens and the last update time")

## Real-world design

- Return `X-RateLimit-Limit`, `X-RateLimit-Remaining`, `Retry-After` headers so clients know how to back off.
- Key by **user/API key**, not just IP (NAT, proxies).
- Use **Redis time** (`TIME` inside the script) if instance clocks drift.
- When Redis fails: *fail-open* (allow) or *fail-closed* (block) is a business decision — make it explicit.

## Exercises

1. Prove the fixed-window weakness: send 5 requests at second 9.9 of a window and 5 at second 10.1. How many get through in 0.2 s?
2. With a sliding window, limit 1,000 req/min for 100,000 users: estimate the maximum memory.
3. Write a Spring filter (`OncePerRequestFilter`) applying the token bucket to every `/api/**`.

```quiz
[
  {"q": "The weakness of the fixed window?", "options": ["Uses a lot of RAM", "Up to 2× the limit can slip through around a window boundary", "Doesn't work with Redis", "No TTL"], "answer": 1, "explain": "Two adjacent windows each allow the full limit."},
  {"q": "Which structure does the sliding window log use?", "options": ["List", "Sorted Set scored by timestamp", "HyperLogLog", "Bitmap"], "answer": 1, "explain": "ZREMRANGEBYSCORE drops old entries, ZCARD counts."},
  {"q": "Why does the token bucket with a 1s gap allow 10 instead of 5?", "options": ["A bug", "The bucket refills 0.5 tokens per second as time passes", "The limit changed", "Redis restarted"], "answer": 1, "explain": "rate = limit / window = 0.5 tokens/s."},
  {"q": "Why use Lua for the sliding window and token bucket?", "options": ["Lua looks nicer", "To read–compute–write atomically, with no races between requests", "Redis requires it", "For encryption"], "answer": 1, "explain": "A script runs to completion without other commands interleaving."}
]
```
