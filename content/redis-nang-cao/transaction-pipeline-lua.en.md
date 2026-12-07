---
objectives:
  - Use MULTI/EXEC + WATCH for optimistic locking and understand that Redis transactions "have no rollback" (case R15)
  - Cut network round-trips with pipelining and measure the speedup (case R16)
  - Write an atomic Lua script for a flash sale that prevents overselling and duplicate purchases (case R17)
  - Choose between MULTI, pipelines and Lua
---

## MULTI/EXEC + WATCH — R15

`MULTI` opens a command queue; `EXEC` runs every queued command **back-to-back** (no other client's command in between). But commands inside `MULTI` **cannot read each other's results** — to "read, then decide" you add `WATCH`:

- `WATCH A` → if another client modifies A before `EXEC`, **EXEC is cancelled** (returns `null`) → the application retries. This is **optimistic locking**.

```java
ops.watch(A);
long balance = Long.parseLong(ops.opsForValue().get(A));
if (balance < amount) { ops.unwatch(); return null; }
ops.multi();
ops.opsForValue().decrement(A, amount);
ops.opsForValue().increment(B, amount);
return ops.exec();                       // null/empty if A changed → the loop retries
```

```bash
curl -X POST 'localhost:8080/api/redis/r15/transaction?conflict=true'
```

![R15 result: attempt 1 EXEC cancelled because another client did INCRBY A 5; attempt 2 succeeds [75, 30]; MULTI with a failing command still writes lab:tx:after](/images/results/R15.png "R15 — WATCH detects the conflict; Redis transactions don't roll back")

1. `SET A 100, B 0`. Attempt 1: after we `WATCH A`, another client runs `INCRBY A 5` → `EXEC` **is cancelled** (`EXEC bị huỷ … → thử lại` = "EXEC cancelled … → retry").
2. Attempt 2: re-read A = 105, transfer 30 → `EXEC` returns `[75, 30]`. Finally `A = 75, B = 30` — the other client's +5 is not lost.
3. **No rollback**: inside `MULTI`, `INCR lab:tx:text` fails (the value "abc" is not a number) but `SET lab:tx:after` **is still written** (`vẫn được ghi` = "still written"). Redis only discards everything on a syntax error while queuing; runtime errors let the other commands run.

## Pipelining — R16

Each Redis command costs a network round-trip (RTT). Redis executes `INCR` in a few hundred nanoseconds, but the RTT to the server can be 0.05–1 ms → **time is mostly spent waiting on the network**. A pipeline sends many commands in one go and reads all the replies at once.

```java
// sequential: 5,000 round-trips
for (int i = 0; i < ops; i++) redis.opsForValue().increment(key1);

// pipeline: send 5,000 commands, read 5,000 replies
var results = redis.executePipelined((RedisCallback<Object>) c -> {
    for (int i = 0; i < ops; i++) c.stringCommands().incr(k);
    return null;
});
```

```bash
curl -X POST 'localhost:8080/api/redis/r16/pipeline?ops=5000'
```

![R16 result: 5000 commands sequentially 263ms, pipelined 52ms, 5.1× faster; both keys reach 5000](/images/results/R16.png "R16 — sequential vs pipelined")

- Sequential **263 ms**, pipelined **52 ms** → **×5.1** faster, both keys reach 5,000. Redis is on the same machine (tiny RTT); over a real network the factor is usually **much larger** (×10–×50).
- A pipeline is **not atomic**: other clients' commands may interleave. It only optimises the network.
- Huge pipelines use buffer memory on both client and server — split into batches of a few hundred to a few thousand commands. Lesson C03 uses a pipeline to write a whole batch of page views from Kafka.

## Lua scripts — R17 flash sale

Problem: 10 items, 100 concurrent requests, each person may buy only once. The "naive" way:

```java
if (SISMEMBER buyers user) return -2;          // already bought
long stock = GET stock;
if (stock <= 0) return -1;                      // sold out
Thread.sleep(2);                                // gap between checking and decrementing
DECR stock; SADD buyers user;
```

There is a gap between "check" and "decrement" → many requests see stock available at once. Lua merges everything into **one atomic step** on the server:

```lua
-- flash_sale.lua: KEYS[1] = stock, KEYS[2] = set of buyers; ARGV[1] = userId, ARGV[2] = quantity
if redis.call('SISMEMBER', KEYS[2], ARGV[1]) == 1 then return -2 end
local stock = tonumber(redis.call('GET', KEYS[1]) or '0')
local qty = tonumber(ARGV[2])
if stock < qty then return -1 end
redis.call('DECRBY', KEYS[1], qty)
redis.call('SADD', KEYS[2], ARGV[1])
return stock - qty
```

```bash
curl -X POST 'localhost:8080/api/redis/r17/flash-sale?stock=10&requests=100&atomic=false'
curl -X POST 'localhost:8080/api/redis/r17/flash-sale?stock=10&requests=100&atomic=true'
```

![R17 result: non-atomic sells 100, stock -90, oversold; Lua sells exactly 10, 80 sold out, 10 duplicate buyers, stock 0](/images/results/R17.png "R17 — overselling and how Lua prevents it")

| | Sold | Sold out | Duplicate | Final stock | Oversold? |
|---|---|---|---|---|---|
| GET then DECR | **100** | 0 | 0 | **−90** | **Yes** |
| Lua | **10** | 80 | 10 | 0 | No |

- The naive way sells **100 of 10** items, stock goes to −90, and duplicate buyers are not detected (all 20 repeat buyers got through).
- Lua sells **exactly 10**; 80 requests get "sold out"; **10** are rejected because that person already bought.

![RedisInsight: Set lab:sale:buyers with exactly 10 buyers](/images/ui/ri-sale-buyers.png "lab:sale:buyers — 10 successful buyers")

Notes on Lua:

- A script **blocks all of Redis** while it runs — keep it short, no big loops.
- Every key a script touches must be passed via `KEYS` (required for Redis Cluster: keys must share a slot, use a hash tag such as `{sale}`).
- Spring sends scripts with `EVALSHA` (by SHA1) and falls back to `EVAL` if the server does not have it yet.
- Redis 7+ has **Functions** (`FUNCTION LOAD`) — script libraries persisted on the server.

## Which tool?

| Need | Tool |
|---|---|
| Many independent commands, just need speed | **Pipeline** |
| Several writes that must run back-to-back, no reads in between | **MULTI/EXEC** |
| Read → decide → write, few conflicts | **WATCH + MULTI/EXEC** (retry on conflict) |
| Read → decide → write, many conflicts / complex logic | **Lua script** |

## Exercises

1. Run R16 with `ops=100` and `ops=50000`. Plot the speedup against the number of commands.
2. Modify R17 so each person can buy up to 2 items (hint: a Hash `user → quantity` instead of a Set).
3. Rewrite R15's A → B transfer in Lua. Compare the complexity.

```quiz
[
  {"q": "After WATCH A, another client modifies A before EXEC. Result?", "options": ["EXEC runs normally", "EXEC is cancelled and returns null", "Redis reports a syntax error", "A is locked"], "answer": 1, "explain": "Optimistic locking: the application retries."},
  {"q": "Inside MULTI, one command fails at runtime (INCR on a string). What about the others?", "options": ["Rolled back", "Still executed", "Not queued", "Redis restarts"], "answer": 1, "explain": "Redis transactions have no rollback."},
  {"q": "Pipelining is faster because?", "options": ["Commands run in parallel on several threads", "It reduces network round-trips", "It compresses data", "It skips permission checks"], "answer": 1, "explain": "Send many commands at once, read the replies at once."},
  {"q": "Why does GET-then-DECR sell 100 of 10?", "options": ["Redis bug", "There is a gap between check and decrement; many requests see stock available", "Because of pipelining", "Because of TTL"], "answer": 1, "explain": "Lua merges check + decrement into one atomic step."}
]
```
