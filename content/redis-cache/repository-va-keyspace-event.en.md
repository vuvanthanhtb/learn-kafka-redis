---
objectives:
  - Store entities in Redis with Spring Data Redis repositories (@RedisHash, @Indexed, @TimeToLive) (case R19)
  - Understand the key layout a repository creates: a Hash per entity, Sets for indexes
  - Receive an event when a key expires using keyspace notifications (case R18) and know their limits
---

## Spring Data Redis repositories

When data is entity-shaped (login sessions, carts, OTP codes) you can use a JPA-style repository instead of hand-written Redis commands:

```java
@RedisHash("lab:sessions")
public record UserSession(@Id String id,
                          @Indexed String userId,       // index for findByUserId
                          String device,
                          Instant createdAt,
                          @TimeToLive Long ttlSeconds) {}  // per-entity TTL

public interface UserSessionRepository extends CrudRepository<UserSession, String> {
    List<UserSession> findByUserId(String userId);
}
```

The repository maps each entity to these keys:

| Key | Type | Content |
|---|---|---|
| `lab:sessions:{id}` | Hash | Entity fields + `_class` |
| `lab:sessions` | Set | All ids (for `findAll`, `count`) |
| `lab:sessions:userId:{userId}` | Set | Index: ids with this `userId` |
| `lab:sessions:{id}:idx` | Set | Indexes that contain the entity (for cleanup on delete) |

### Run the lab

```bash
curl -X POST 'localhost:8080/api/redis/r19/sessions?userId=u1&device=iphone'
curl -X POST 'localhost:8080/api/redis/r19/sessions?userId=u1&device=macbook'
curl 'localhost:8080/api/redis/r19/sessions?userId=u1'
curl localhost:8080/api/redis/r19/sessions/<id>/raw
```

![R19 result: 2 sessions for u1 (iphone, macbook) TTL 600; findByUserId returns 2; raw HGETALL, TTL 600, SMEMBERS of the userId index](/images/results/R19.png "R19 — entities, indexes and the raw data underneath")

- `findByUserId("u1")` returns **2 sessions**: the repository reads Set `lab:sessions:userId:u1`, then `HGETALL`s each id.
- The `raw` endpoint shows the real data: a Hash with `_class`, `createdAt`, `device`, `id`, `ttlSeconds`, `userId`; `TTL = 600`.
- `Instant` is stored as an ISO-8601 string.

![RedisInsight: Hash lab:sessions:<id> with its fields and TTL](/images/ui/ri-session.png "RedisInsight — a session stored as a Hash")

> **Warning about TTLs and indexes**: when the Hash expires, Redis only deletes that Hash; the `lab:sessions` Set and the index **still hold the old id**. Spring Data cleans them by listening to expiry events — you need `@EnableRedisRepositories(enableKeyspaceEvents = ON_STARTUP)`, which keeps a "phantom key" (`...:phantom`). The lab uses the default configuration, so you may see "orphan" ids after 10 minutes. For large data sets, many teams manage keys themselves instead of using repositories.

## Keyspace notifications — "tell me when a key expires"

Redis can **publish a Pub/Sub event** whenever a key changes. Enable it with `notify-keyspace-events` (the lab's docker-compose sets `Ex`):

- `E` — publish *keyevent* events: channel `__keyevent@<db>__:<event>`, message = key name.
- `x` — **expired** events.

```java
container.addMessageListener((message, pattern) -> {
    String key = new String(message.getBody(), StandardCharsets.UTF_8);
    if (key.startsWith("lab:"))
        log.add("redis.r18", "key HẾT HẠN: %s (kênh %s)", key, new String(message.getChannel(), UTF_8));
}, new PatternTopic("__keyevent@*__:expired"));
```

```bash
curl -X POST 'localhost:8080/api/redis/r18/expire?key=lab:ks:otp:0900000000&seconds=3'
sleep 5
curl 'localhost:8080/api/logs?channel=redis.r18'
```

![R18 result: key lab:ks:otp:0900000000 expires after 3s, event on channel __keyevent@0__:expired; other lab:* keys expiring too](/images/results/R18.png "R18 — expiry events for the OTP and other keys")

- After ~3 seconds the listener logs `key HẾT HẠN: lab:ks:otp:0900000000 (kênh __keyevent@0__:expired)` ("key EXPIRED … (channel …)").
- The log also catches other lab keys that just expired: the lock `lab:str:lock` (R01), the rate-limit counters `lab:rl:sliding:alice`, `lab:rl:bucket:burst-…` (R12) — the listener hears **every** expiring key in db 0.

Uses: OTP expiry notices, releasing expired reservations, closing sessions, simple delay queues.

### Important limits

1. **Not exactly on time**: Redis deletes expired keys when someone touches them (*lazy*) or when the background cycle samples them (*active*, ~10 times/s, random sampling). Events can be late.
2. **Fire-and-forget**: it is Pub/Sub — if the app is offline at that moment, the event is **lost forever**.
3. Several subscribing instances → **every instance receives it** → you need duplicate protection.
4. In Redis Cluster, each node only publishes events for its own keys.

Important work (refunding an expired reservation) should use a Sorted Set delay queue or Kafka; keyspace events are just a "convenience" signal.

## Exercises

1. Create a session then `DELETE` it via `repository.deleteById` (add an endpoint). Check in RedisInsight whether the index Sets are cleaned up.
2. Set `notify-keyspace-events` to `KEA` with `redis-cli -p 6380 CONFIG SET` and subscribe to `__keyspace@0__:lab:ks:*` with `redis-cli PSUBSCRIBE`. Watch the `set`, `expire`, `expired` events.
3. Design a Sorted Set delay queue (score = run time) that could replace keyspace events for "cancel unpaid orders after 15 minutes".

```quiz
[
  {"q": "What does @Indexed on the userId field create in Redis?", "options": ["A new Hash", "A Set lab:sessions:userId:{userId} holding ids", "A Sorted Set", "A RediSearch index"], "answer": 1, "explain": "findByUserId reads this index Set."},
  {"q": "What does notify-keyspace-events Ex mean?", "options": ["Enable all events", "Publish keyevent notifications for expired events", "Disable events", "Log to a file only"], "answer": 1, "explain": "E = keyevent channel, x = expired."},
  {"q": "Why not rely on keyspace events for refunds?", "options": ["Too slow", "They are fire-and-forget Pub/Sub: an offline app loses them, and timing is imprecise", "They use too much RAM", "Redis doesn't support them"], "answer": 1, "explain": "Use something durable like a ZSET delay queue or Kafka."},
  {"q": "When an entity Hash expires, does the index Set remove its id automatically?", "options": ["Yes, Redis does it", "No, Spring Data must listen to keyspace events to clean up", "Yes with @Id", "Only in Redis Cluster"], "answer": 1, "explain": "Enable enableKeyspaceEvents so the repository cleans the indexes."}
]
```
