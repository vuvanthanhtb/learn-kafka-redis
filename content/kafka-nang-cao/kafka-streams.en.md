---
objectives:
  - Understand Kafka Streams: a stream-processing library that runs inside your app, no separate cluster
  - Read a topology: stream → flatMapValues → filter → groupBy → count → to (case K15)
  - Know state stores, changelog topics, repartition topics and Interactive Queries
---

## What is Kafka Streams?

Kafka Streams is a **Java library** (not a server) for transforming event streams: filtering, mapping, joins, aggregations, windowed counts… Each app instance is a consumer + producer; state (counters, join tables) lives in a local **state store** (RocksDB) backed up to a **changelog topic** for recovery when an instance dies.

![Word-count topology: lab.streams.text → flatMapValues → filter → groupBy (repartition) → count (state store + changelog) → lab.streams.wordcount](/images/diagrams/kafka-streams.svg "The K15 word-count topology")

## The lab topology

```java
@Bean
KStream<String, String> wordCountStream(StreamsBuilder builder) {
    KStream<String, String> text = builder.stream(STREAMS_TEXT, Consumed.with(Serdes.String(), Serdes.String()));
    text.flatMapValues(line -> Arrays.asList(line.toLowerCase().split("[^\\p{L}\\p{N}]+")))  // split words, keep Vietnamese diacritics
        .filter((key, word) -> !word.isBlank())
        .groupBy((key, word) -> word, Grouped.with(Serdes.String(), Serdes.String()))       // key becomes the word → repartition
        .count(Materialized.<String, Long, KeyValueStore<Bytes, byte[]>>as("word-counts")  // state store
                .withKeySerde(Serdes.String()).withValueSerde(Serdes.Long()))
        .toStream()
        .to(STREAMS_COUNTS, Produced.with(Serdes.String(), Serdes.Long()));
    return text;
}
```

- `\p{L}` matches any Unicode letter, so Vietnamese words like "đếm", "từ", "bền" stay intact.
- `groupBy` **changes the key** → Streams writes data to an internal `...-word-counts-repartition` topic so all records for a word land in one partition before counting.
- `count` produces a `KTable<String, Long>`; every change is pushed to `lab.streams.wordcount` (the lab sets `statestore.cache.max.bytes: 0` to see every update rather than batched ones).

The lab also reads the **state store directly** (Interactive Query) — no need to read the output topic:

```java
ReadOnlyKeyValueStore<String, Long> store = streams.store(
        StoreQueryParameters.fromNameAndType("word-counts", QueryableStoreTypes.keyValueStore()));
```

## Run the lab

The two input sentences are Vietnamese ("Kafka Streams counts words, Kafka counts every single word" and "Redis is fast, Kafka is durable, Kafka and Redis are a pair"):

```bash
curl -X POST 'localhost:8080/api/kafka/k15/text?text=Kafka Streams đếm từ, Kafka đếm từng từ một'
curl -X POST 'localhost:8080/api/kafka/k15/text?text=Redis nhanh, Kafka bền, Kafka và Redis là bộ đôi'
sleep 3
curl 'localhost:8080/api/kafka/k15/counts?top=8'
curl 'localhost:8080/api/logs?channel=kafka.k15'
```

![K15 result: state RUNNING, 13 distinct words, top kafka=4, redis=2, từ=2, đếm=2; log updates for 'kafka'=1..4](/images/results/K15.png "K15 — counts update sentence by sentence")

- Sentence 1 has "kafka" ×2, "đếm" ×2, "từ" ×2 ("từng" is a different word). Sentence 2 adds "kafka" ×2, "redis" ×2.
- Interactive Query: `state = RUNNING`, **13** distinct words, top: `kafka = 4`, `redis = 2`, `từ = 2`, `đếm = 2`.
- The output-topic log shows **every increment** as a new record: `'kafka' = 1`, `= 2`, `= 3`, `= 4`. The output topic is the *changelog* of the count table — consumers only need the latest value per key.

In Kafka UI, `lab.streams.wordcount` has 19 records (one per update), keyed by word. The value column shows odd characters because the value is an 8-byte `Long` and Kafka UI reads it as a string by default — choose *Value Serde → Int64* to see the counts:

![Kafka UI: topic lab.streams.wordcount with 19 records, keys are words (kafka, redis, bền, đôi…), binary Long values](/images/ui/ku-wordcount.png "lab.streams.wordcount — the update stream of the count table")

Two internal topics created by Streams also appear (see `GET /api/kafka/k16/topics`): `kafka-redis-lab-streams-word-counts-changelog` and `kafka-redis-lab-streams-word-counts-repartition`.

## KStream vs KTable

| | KStream | KTable |
|---|---|---|
| Meaning | A sequence of **events** (each record is something that happened) | **Current state** per key (a newer record overwrites the older one) |
| Example | Each sentence sent in | How often each word has appeared |
| Suitable topic | time-based retention | **compacted** (next lesson) |

## Exercises

1. Add `.filter((k, w) -> w.length() > 2)` to drop short words. Rerun and compare `distinctWords`.
2. Switch to counting per **1-minute window**: `groupBy(...).windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(1))).count()`.
3. Stop the app midway and start it again: are the counts lost? Which mechanism saves them?

```quiz
[
  {"q": "Where does Kafka Streams run?", "options": ["On the Kafka brokers", "Inside your own Java application (it is a library)", "On a Flink cluster", "In Redis"], "answer": 1, "explain": "No separate processing cluster is needed."},
  {"q": "Why does groupBy create a repartition topic?", "options": ["To compress data", "The key becomes the word; records with the same key must reach the same partition before counting", "To act as a DLT", "To store offsets"], "answer": 1, "explain": "Counting per key requires all records of a key in the same task."},
  {"q": "What protects a state store from loss?", "options": ["Redis", "A changelog topic in Kafka", "RAID disks", "Nothing"], "answer": 1, "explain": "A new instance restores the store by replaying the changelog."},
  {"q": "What does an Interactive Query allow?", "options": ["Sending SQL to Kafka", "Reading the app's local state store directly", "Deleting topics", "Changing offsets"], "answer": 1, "explain": "K15 uses it to get the top words without reading the output topic."}
]
```
