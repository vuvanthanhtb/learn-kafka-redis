---
objectives:
  - Understand the idempotent producer, the transactional producer and the read_committed/read_uncommitted isolation levels
  - Observe records of an aborted transaction: still in the log but invisible to read_committed consumers (case K10)
  - Build an exactly-once consume → process → produce flow with KafkaTransactionManager
  - Know the limit of exactly-once: only within Kafka
---

## Three layers of guarantees

1. **Idempotent producer** (`enable.idempotence=true`, enabled in the lab): the broker tags each record with `producerId + sequence`, so producer retries never create duplicates **within a partition**.
2. **Transactional producer** (`transactional.id`): writes to **several partitions/topics** all-or-nothing. The broker appends COMMIT/ABORT *control records*.
3. **Consumer `isolation.level=read_committed`**: only reads records of COMMITTED transactions; ABORTED records are filtered out.

![Transaction: begin → send step 1, step 2 → commit/abort; read_committed sees only committed data, read_uncommitted sees everything](/images/diagrams/kafka-transaction.svg "Kafka transactions and isolation levels")

## Case K10 (part 1) — commit and abort

```java
@Bean
ProducerFactory<String, Object> txProducerFactory(KafkaProperties properties) {
    var pf = new DefaultKafkaProducerFactory<String, Object>(properties.buildProducerProperties());
    pf.setTransactionIdPrefix("lab-tx-");      // enables transactions
    return pf;
}

txKafka.executeInTransaction(t -> {
    t.send(TX, id, "tx " + id + " – bước 1");   // step 1
    t.send(TX, id, "tx " + id + " – bước 2");   // step 2
    t.flush();                                  // push to the broker first so the ABORT is visible
    if (fail) throw new IllegalStateException("lỗi giữa transaction");
    return null;
});

@KafkaListener(..., groupId = "lab-tx-committed",   properties = "isolation.level=read_committed")
@KafkaListener(..., groupId = "lab-tx-uncommitted", properties = "isolation.level=read_uncommitted")
```

```bash
curl -X POST 'localhost:8080/api/kafka/k10/tx?fail=false'
curl -X POST 'localhost:8080/api/kafka/k10/tx?fail=true'
```

Results (see the combined image below):

- tx `94eced` **COMMITTED** → both consumers receive "bước 1" and "bước 2" (step 1 and step 2).
- tx `8f93ec` **ABORTED** → only the `read_uncommitted` consumer receives them; the `read_committed` consumer **sees nothing**.

Records of the aborted transaction **are still in the log** — Kafka UI shows all 4. Note the offsets jump from 1 to 3: offset 2 is taken by the COMMIT *control record*.

![Kafka UI: lab.tx has offsets 0,1 (tx 94eced) and 3,4 (tx 8f93ec); offset 2 is a control record](/images/ui/ku-tx-messages.png "lab.tx — aborted records are still in the log")

## Case K10 (part 2) — exactly-once consume → process → produce

The classic problem: read from `lab.tx.in`, transform, write to `lab.tx.out`. If it crashes after writing the output but before committing the input offset → reprocessing → **duplicate output**. The fix: put the **input offset** in the **same transaction** as the output (`sendOffsetsToTransaction`). Spring does this when the container has a `KafkaTransactionManager`:

```java
@KafkaListener(id = "k10-eos", topics = TX_IN, groupId = "lab-tx-eos", containerFactory = "eosFactory",
        properties = "isolation.level=read_committed")
public void process(String text, @Header(KafkaHeaders.OFFSET) long offset) {
    txKafka.send(TX_OUT, text.toUpperCase());        // joins the container's transaction
    if (text.contains("boom")) throw new IllegalStateException("error after sending → rollback");
}
```

```bash
curl -X POST 'localhost:8080/api/kafka/k10/eos?text=exactly once'
curl -X POST 'localhost:8080/api/kafka/k10/eos?text=boom'
sleep 8
curl 'localhost:8080/api/logs?channel=kafka.k10'
```

![K10 result: COMMITTED seen by both consumers, ABORTED only by read_uncommitted; EOS: EXACTLY ONCE committed, BOOM sent 3 times, all rolled back, then skipped](/images/results/K10.png "K10 — transactions, isolation levels and exactly-once")

- `exactly once` → `EXACTLY ONCE` is sent inside the transaction → the output consumer (read_committed) receives it **exactly once** (`output đã commit` = "output committed").
- `boom` → the listener sends `BOOM` and then throws → the transaction rolls back and `BOOM` is discarded. The error handler retries → **3 times** "đã gửi 'BOOM'" ("sent 'BOOM'") but **none** reaches the output consumer. After 3 attempts the input offset is skipped.

![Kafka UI: lab.tx.out has a single record EXACTLY ONCE at offset 0](/images/ui/ku-tx-out.png "lab.tx.out — only the committed record, no BOOM")

On `lab.tx.out`, Kafka UI lists only **one** record, `EXACTLY ONCE`. Unlike part 1 (which called `flush()`, so the aborted records had reached the broker), here `BOOM` was still in the producer's buffer when the transaction was aborted: `abortTransaction()` drops unsent batches, so they never appear in the log. Either way, a `read_committed` consumer never sees data from an aborted transaction.

## Limits of exactly-once

- It only holds when **both input and output are Kafka**. If the listener writes to a DB, calls an API, adds points in Redis… those effects are **not** rolled back with the Kafka transaction → you need **idempotency** (lesson C01) or the *outbox* pattern.
- Transactions add round-trips to the transaction coordinator: the `fail=false` request took ~540 ms the first time (initialising the transactional producer); later ones are much faster.
- Every downstream consumer must use `read_committed`, otherwise it still reads aborted records.

## Exercises

1. Call `tx?fail=true` 5 times and look at `lab.tx` in Kafka UI: how much does the offset grow each time? Why?
2. In `process()`, add a Redis `INCR` before throwing for `boom`. After 3 rollbacks, what is the Redis value? Draw a conclusion.
3. Which configuration enables exactly-once in Kafka Streams? (Hint: `processing.guarantee`.)

```quiz
[
  {"q": "What does a read_committed consumer read from an ABORTED transaction?", "options": ["All records", "No records", "Only the first record", "Only the control record"], "answer": 1, "explain": "Aborted records are filtered out."},
  {"q": "Are records of an aborted transaction still in the log?", "options": ["Deleted immediately", "Yes, with an ABORT control record", "Moved to the DLT", "Compacted away"], "answer": 1, "explain": "Kafka UI and read_uncommitted consumers still see them."},
  {"q": "Exactly-once consume→process→produce is achieved by?", "options": ["Committing offsets before processing", "Sending the output and the input offsets in the same transaction", "Using a Redis lock", "Increasing retries"], "answer": 1, "explain": "sendOffsetsToTransaction ties the offset commit to the transaction."},
  {"q": "The EOS listener also writes to PostgreSQL. Does the Kafka transaction roll back the DB row?", "options": ["Yes", "No — you need idempotency or an outbox", "Yes with read_committed", "Only if the DB is on the same machine"], "answer": 1, "explain": "Kafka's exactly-once only covers Kafka."}
]
```
