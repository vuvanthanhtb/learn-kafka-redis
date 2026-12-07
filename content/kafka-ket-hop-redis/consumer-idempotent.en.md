---
objectives:
  - Understand why Kafka's at-least-once delivery leads to duplicate processing and why consumers must be idempotent
  - Suppress duplicates with a SET NX marker in Redis keyed by eventId (case C01)
  - Handle mid-processing failures correctly: remove the marker so the next delivery reprocesses
---

## Where do duplicates come from?

Earlier lessons showed many ways a record is delivered **more than once**:

- The consumer finished processing but crashed before committing the offset (at-least-once, lesson K07).
- A rebalance mid-way — the partition moves to another consumer, which reads from the committed offset.
- An upstream producer resends the same event (business-level retry, a user double-clicking).
- A deliberate replay (lesson K14).

Kafka's exactly-once (lesson K10) does not help when the effect is **outside Kafka** (DB, Redis, sending email). The robust approach is an **idempotent consumer**: processing an event once or ten times gives the same result.

![Three deliveries of the same eventId: the first SET NX succeeds → balance updated; the next two SET NX fail → skipped](/images/diagrams/combo-idempotent.svg "An idempotent consumer with a Redis marker")

## Case C01 — credit a balance exactly once

The producer sends **the same event** (same `eventId`) 3 times to simulate duplicate delivery:

```java
var event = new DomainEvent(UUID.randomUUID().toString(), account, amount, Instant.now());
for (int i = 0; i < times; i++) kafka.send(IDEMPOTENT, event.eventId(), event);
```

The consumer uses a **marker** `lab:idem:processed:{eventId}`:

```java
@KafkaListener(id = "c01-idempotent", topics = IDEMPOTENT, groupId = "lab-idempotent")
public void onEvent(DomainEvent event) {
    String marker = "lab:idem:processed:" + event.eventId();
    Boolean first = redis.opsForValue().setIfAbsent(marker, "processing", Duration.ofDays(1));  // SET NX EX
    if (!Boolean.TRUE.equals(first)) {
        log.add("combo.c01", "BỎ QUA bản trùng của %s", event.eventId());   // skipped duplicate
        return;
    }
    try {
        Long balance = redis.opsForHash().increment(BALANCES, event.account(), event.amount());  // HINCRBY
        redis.opsForValue().set(marker, "done", Duration.ofDays(1));
    } catch (RuntimeException e) {
        redis.delete(marker);            // failure → remove the marker so the next delivery is processed
        throw e;
    }
}
```

```bash
curl -X POST 'localhost:8080/api/combo/c01/events?account=acc-1&amount=100&times=3'
sleep 2
curl localhost:8080/api/combo/c01/balances
curl 'localhost:8080/api/logs?channel=combo.c01'
```

![C01 result: the same eventId sent 3 times; first acc-1 += 100 → 100; the next two SKIPPED as duplicates; balances acc-1 = 100](/images/results/C01.png "C01 — 3 deliveries, the balance is credited once")

- 3 records with the same `eventId` reach the consumer.
- First: `SET NX` succeeds → `acc-1 += 100 → 100` (`xử lý` = "processed"), the marker becomes `done`.
- The next two: `SET NX` fails → **BỎ QUA bản trùng** ("skipped duplicate").
- `GET /balances` → `{"acc-1": "100"}`, not 300.

In RedisInsight the balance Hash only has `acc-1 = 100`, while Kafka UI shows the topic really holds 3 identical records:

![RedisInsight: Hash lab:idem:balances with acc-1 = 100](/images/ui/ri-idem-balances.png "lab:idem:balances — the balance after 3 deliveries")

![Kafka UI: topic lab.idempotent with 3 records sharing the eventId key](/images/ui/ku-idempotent.png "lab.idempotent — three identical records")

## Subtleties

1. **Record key = eventId** → all duplicates land in the same partition and are processed **sequentially** by one consumer. So the `processing` state is practically never contended.
2. **The marker and the effect are not atomic together**: if the consumer dies **after** `HINCRBY` but **before** writing `done`, the `processing` marker remains → the redelivery is skipped (correct, it was already credited). If it dies **before** `HINCRBY` → the marker is stuck at `processing` until its TTL, and the event is wrongly skipped. When you need absolute rigour, combine check + effect in **one Lua script**, or store the marker **in the same transaction** as the business data in the DB (a `processed_events` table with a unique key).
3. **The marker TTL** must exceed the window in which a duplicate can appear (topic retention, replay horizon). The lab uses 1 day.
4. Prefer **naturally idempotent operations** where possible: `SET status=PAID` is idempotent, `INCRBY` is not.

## Exercises

1. Write a Lua script combining "SET NX marker + HINCRBY" into one step, replacing the Java code.
2. Send 10 different events, each 3 times, across 3 accounts. Check the total balance.
3. Simulate a failure: throw when `amount == 13`. Watch the K08-style retries in the log and whether the marker gets stuck.

```quiz
[
  {"q": "Why should Kafka consumers be idempotent?", "options": ["Kafka is slow", "At-least-once delivery and replays can deliver a record several times", "Redis requires it", "Because of the DLT"], "answer": 1, "explain": "Duplicates are normal in distributed systems."},
  {"q": "Which Redis command does the C01 marker use to detect duplicates?", "options": ["GET", "SET NX EX", "INCR", "PUBLISH"], "answer": 1, "explain": "Only the first SET NX succeeds."},
  {"q": "Why delete the marker on failure?", "options": ["To save RAM", "So the next delivery is processed instead of being skipped", "So Kafka commits the offset", "It isn't needed"], "answer": 1, "explain": "Otherwise an unfinished event would be treated as a duplicate."},
  {"q": "Which operation is naturally idempotent?", "options": ["INCRBY balance 100", "SET order:1:status PAID", "RPUSH log x", "ZINCRBY lb 10 an"], "answer": 1, "explain": "Writing the same value repeatedly gives the same result."}
]
```
