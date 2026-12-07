---
objectives:
  - Understand non-blocking retry: move failed records to retry topics with increasing delays
  - Configure @RetryableTopic with attempts, exponential backoff, exclude and @DltHandler (case K09)
  - Know the trade-off: the partition is not blocked, but ordering between failed and new records is lost
---

## Why non-blocking retry?

In the previous lesson, while one record retried, **every record behind it waited**. For payments, one transaction timing out at the payment gateway should not freeze thousands of others.

Idea: on failure → **publish the record to another topic** (`...-retry-1000`) and commit the main topic's offset immediately. Another consumer reads the retry topic, **waits for the delay**, then retries. Fails again → `...-retry-2000`, then `...-retry-4000`, and finally `...-dlt`.

![Main topic lab.payments → retry-1000 → retry-2000 → retry-4000 → dlt; the main partition is never blocked](/images/diagrams/kafka-retry-topic.svg "Retry topics: backoff 1s → 2s → 4s, then DLT")

## Case K09 — payments

```java
@RetryableTopic(
        attempts = "4",                                          // 1 main attempt + 3 retries
        backOff = @BackOff(delay = 1000, multiplier = 2.0),      // 1s, 2s, 4s
        exclude = IllegalArgumentException.class,                // this error → DLT immediately
        dltStrategy = DltStrategy.FAIL_ON_ERROR,
        numPartitions = "1", replicationFactor = "1")
@KafkaListener(id = "k09-payments", topics = PAYMENTS, groupId = "lab-payments")
public void onPayment(PaymentEvent payment, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
    int attempt = attempts.merge(payment.paymentId(), 1, Integer::sum);
    if (payment.failTimes() < 0) throw new IllegalArgumentException("thẻ bị từ chối – không retry");   // card declined
    if (attempt <= payment.failTimes()) throw new IllegalStateException("cổng thanh toán timeout");   // gateway timeout
    log.add("kafka.k09", "%s THÀNH CÔNG ở lần %d", payment.paymentId(), attempt);
}

@DltHandler
public void onDlt(PaymentEvent payment, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) { ... }
```

Spring Kafka **creates** topics `lab.payments-retry-1000`, `-retry-2000`, `-retry-4000`, `lab.payments-dlt` and their listeners automatically. The `failTimes` field in the payload says how many initial attempts the payment fails.

```bash
curl -X POST 'localhost:8080/api/kafka/k09/payments?amount=150000&failTimes=2'
curl -X POST 'localhost:8080/api/kafka/k09/payments?amount=990000&failTimes=9'
curl -X POST 'localhost:8080/api/kafka/k09/payments?amount=50000&failTimes=-1'
sleep 10
curl 'localhost:8080/api/logs?channel=kafka.k09'
```

![K09 result: pay-0a1985 succeeds on attempt 3 on retry-2000; pay-6e7b41 goes through retry-1000/2000/4000 then DLT after 4 attempts; pay-5c4bc4 straight to DLT after 1](/images/results/K09.png "K09 — three payments, three fates")

Following each payment in the log (`lần N trên topic X` = "attempt N on topic X", `vào DLT … sau N lần` = "to DLT after N attempts"):

| Payment | failTimes | Path | Outcome |
|---|---|---|---|
| `pay-0a1985` | 2 | `lab.payments` → `retry-1000` → `retry-2000` | **Success on attempt 3** |
| `pay-6e7b41` | 9 | `lab.payments` → `retry-1000` → `retry-2000` → `retry-4000` | **DLT after 4 attempts** |
| `pay-5c4bc4` | -1 | `lab.payments` | **DLT after 1 attempt** (`IllegalArgumentException` is excluded) |

Key observation: on attempt 1 **all three payments are processed back-to-back** on `lab.payments` (thread `kafka-3`) — a failing payment does not block the next. Retries run on **other threads** (`kafka-31`, `kafka-12`, `kafka-13`), one per retry topic.

In Kafka UI, filtering on `lab.payments` shows the whole topic chain and how many messages passed through each: 3 into the main topic, 2 into `retry-1000`, 2 into `retry-2000`, 1 into `retry-4000`, 2 into `dlt`.

![Kafka UI: topics lab.payments, -retry-1000, -retry-2000, -retry-4000, -dlt and message counts](/images/ui/ku-payments-topics.png "The topic chain created by @RetryableTopic")

![Kafka UI: records in lab.payments-dlt](/images/ui/ku-payments-dlt.png "lab.payments-dlt — two failed payments")

## Blocking or non-blocking retry?

| | Blocking retry (K08) | Retry topics (K09) |
|---|---|---|
| Do later records wait? | Yes | No |
| Per-key ordering kept? | Yes | **No** — a newer record with the same key may be processed before the one being retried |
| Number of topics | 1 + DLT | 1 + N retry + DLT |
| Fits | Rare errors, ordering matters | Common transient errors, independent records (payments, emails) |

> Note: retry topics "wait" by **pausing the partition** until the record is due, not by `Thread.sleep`. The actual delay is ≥ the backoff.

## Exercises

1. Send 20 payments with `failTimes=1` together with 20 with `failTimes=0`. Measure the time until all succeed and compare with K08 (blocking retry).
2. Change to `attempts = "3"` — which topic is no longer created? (Note: the old topic still exists on the broker.)
3. Customer A's payment `P1` is retrying when `P2` (a refund of P1) arrives. What can go wrong? Propose a design.

```quiz
[
  {"q": "With attempts=4 and backoff 1000ms x2, the retry topics are?", "options": ["retry-1000, retry-1000, retry-1000", "retry-1000, retry-2000, retry-4000", "retry-0, retry-1, retry-2", "Only the DLT"], "answer": 1, "explain": "Each retry has its own topic with a doubling delay."},
  {"q": "The biggest advantage of retry topics over blocking retry?", "options": ["Strict ordering", "A failing record does not block other records in the partition", "Fewer topics", "No DLT needed"], "answer": 1, "explain": "The failed record moves away and the main topic's offset commits immediately."},
  {"q": "After how many attempts does pay-5c4bc4 (failTimes=-1) reach the DLT?", "options": ["1", "2", "4", "9"], "answer": 0, "explain": "IllegalArgumentException is in exclude."},
  {"q": "The downside of retry topics?", "options": ["Data loss", "Ordering between records with the same key can be lost", "Doesn't work with Spring", "Uses a lot of Redis RAM"], "answer": 1, "explain": "A newer record may be processed before the one being retried."}
]
```
