---
objectives:
  - Understand lost updates when many processes read–modify–write, and why distributed locks are needed
  - Implement a lock with SET NX PX and a random token, and release it safely with Lua (case R11)
  - Recognise the limits: locks expiring while a process still runs, fencing tokens, Redlock
---

## Lost updates

50 workers each do: `v = GET counter` → work 3 ms → `SET counter v+1`. Because reading and writing are separate, many workers read the same value and overwrite each other.

> For a simple counter, `INCR` (atomic) is enough. A lock is needed when the read–modify–write spans **several steps or systems** (read a DB, call an API, write Redis…) and only one process may do it at a time.

![Distributed lock: A SET NX PX gets the lock with tokenA; B is refused; the lock expires; B acquires it; A's unlock with tokenA is refused by Lua](/images/diagrams/redis-lock.svg "A Redis lock with a token and Lua unlock")

## Lab implementation

**Acquire** — one atomic command, with a TTL so the lock is not held forever if the process dies:

```java
String token = UUID.randomUUID().toString();
redis.opsForValue().setIfAbsent("lab:lock:" + name, token, ttl);   // SET key token NX PX ttl
// failed → sleep a random 2–10 ms and retry until the wait time is up
```

**Release** — delete only when the **token matches**, check and delete in **one** Lua script:

```lua
-- unlock.lua
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
```

If you `GET` then `DEL` as two commands, the lock may expire in between and another process may acquire it → you delete someone else's lock.

## Run the lab

```bash
curl -X POST 'localhost:8080/api/redis/r11/lock/counter?workers=50&useLock=false'
curl -X POST 'localhost:8080/api/redis/r11/lock/counter?workers=50&useLock=true'
curl -X POST localhost:8080/api/redis/r11/lock/safety
```

![R11 result: without lock actual 1, 49 lost updates in 7ms; with lock actual 50, none lost in 193ms; lock safety trace](/images/results/R11.png "R11 — with and without a lock; the lock-expiry scenario")

| | Expected | Actual | Lost updates | Time |
|---|---|---|---|---|
| No lock | 50 | **1** | **49** | 7 ms |
| With lock | 50 | **50** | 0 | 193 ms |

- No lock: 50 virtual threads read `0` almost simultaneously and all write `1` → **49/50** updates lost.
- With lock: exactly 50, but ~27× slower because workers queue up (50 × ~3 ms + waiting). **Locks are for correctness, not speed** — keep the locked section as short as possible.

### The safety scenario (`/lock/safety`)

1. A acquires lock `order-42` with a 1,500 ms TTL → gets a token.
2. B tries → `false` (A holds it).
3. B unlocks with the wrong token → Lua **does not delete** (`false`). `PTTL` is ~1,495 ms.
4. A "hangs" (long GC, slow network)… the lock **expires**.
5. After 1.6 s, B acquires the lock with a new token.
6. A wakes up and unlocks with token A → **does not delete B's lock** (`false`) — the token saved us.
7. B unlocks with token B → `true`.

## Limits to know

- **Step 4 is still dangerous**: A may wake up and **keep writing** data while B also holds the lock. The token only prevents wrong deletes, not A's work. Solutions:
  - **Extend the lock** (watchdog) while work is ongoing — like Redisson.
  - **Fencing tokens**: each acquisition gets an increasing number (`INCR`); the storage system rejects writes with a number lower than one it has seen.
- **A single Redis node** is a single point of failure; failover to a replica can lose the lock (asynchronous replication). Redlock (several independent nodes) reduces the risk but is debated — truly critical data should rely on DB constraints (unique keys, optimistic locking).

## Exercises

1. Replace the read–modify–write with `INCR` and run `useLock=false`. Result?
2. Set the lock TTL to 1 ms in `counterDemo` (shorter than the 3 ms work). Rerun and explain `lostUpdates`.
3. Add a fencing token: `INCR lab:lock:counter:fence` when acquiring, and only `SET counter` if the token ≥ the largest one written so far (hint: Lua).

```quiz
[
  {"q": "Why does a lock need a TTL?", "options": ["For speed", "So the lock releases itself if the holder dies", "Required by SET", "To count acquisitions"], "answer": 1, "explain": "Without a TTL a dead process leaves the lock forever."},
  {"q": "Why must unlock check the token in Lua?", "options": ["Lua is faster", "A separate GET and DEL can delete a lock another process just acquired", "Redis has no DEL", "To encrypt the token"], "answer": 1, "explain": "Check-and-delete must be atomic."},
  {"q": "Without a lock, 50 workers doing read–modify–write produce 1. What is this called?", "options": ["Deadlock", "Lost update", "Phantom read", "Cache miss"], "answer": 1, "explain": "The writes overwrite each other."},
  {"q": "What problem does a fencing token solve?", "options": ["Slow locks", "An old process (whose lock expired) still writing after a new process holds the lock", "Redis out of memory", "Connection loss"], "answer": 1, "explain": "The storage rejects writes with a stale token."}
]
```
