---
objectives:
  - Understand how the course is organised and why Kafka and Redis are learned together through a lab
  - Stand up Kafka 4.1 (KRaft), Redis 7.4, Kafka UI and RedisInsight with Docker Compose
  - Run the Spring Boot lab application (with or without JDK 21 installed)
  - Know how to trigger a case, read the consumer-side log and clean up afterwards
---

## What this course teaches

**Kafka** and **Redis** show up in almost every modern backend, but they solve very different problems:

| | Kafka | Redis |
|---|---|---|
| Nature | Distributed, durable, append-only event log | In-memory key–value store with rich data structures |
| Question it answers | "What happened, and in what order?" | "What is the current value?" (in < 1 ms) |
| Used for | Service-to-service messaging, event sourcing, stream processing, data integration | Caching, sessions, counters, leaderboards, rate limiting, distributed locks |

The course has 4 levels: **Foundations → Intermediate → Advanced → In practice**. Each lesson is tied to one or more **cases** in the [kafka-redis-lab](https://github.com/vuvanthanhtb/kafka-redis-lab): `K01…K18` for Kafka, `R01…R20` for Redis and `C01…C03` for combined scenarios. Read the theory, run the exact commands in the lesson, then **compare your output with the images in the lesson**.

> Every lesson has three kinds of image: **Diagrams** (concepts), **Lab results** (request, response and consumer-side log of a case) and **Screenshots** (Kafka UI, RedisInsight, Swagger). Click an image to open it at full size.
>
> The lab application logs in Vietnamese, so the result images show Vietnamese log lines. Each lesson explains what those lines mean (for example *nhận* = received, *xử lý THÀNH CÔNG sau 2 lần* = processed successfully after 2 attempts, *BỎ QUA bản trùng* = skipped duplicate).

## Lab architecture

![Lab architecture: the browser calls the Spring Boot app over REST; the app talks to Kafka and Redis running in Docker](/images/diagrams/lab-architecture.svg "kafka-redis-lab architecture")

- **Kafka 4.1.1** runs in **KRaft** mode: a single node is both broker and controller, no ZooKeeper. The app connects to `localhost:9092`.
- **Redis 7.4** is mapped to port **6380** (so it does not clash with a local Redis on 6379), with AOF enabled and `notify-keyspace-events Ex` (used in the expiry-events lesson).
- **Spring Boot 4.1 app** (Java 21, virtual threads) on port **8080**. Each case is its own class (`K08RetryDltCase`, `R17LuaFlashSaleCase`…) triggered over REST.
- **LabLog**: every consumer/listener writes its results to an in-memory log, read with `GET /api/logs?channel=...`. This is your window into what the consumer side did.
- **Kafka UI (kafbat)** on `:8081` and **RedisInsight** on `:5540` for visual inspection.

## Step 1 — Get the source and start the infrastructure

```bash
git clone https://github.com/vuvanthanhtb/kafka-redis-lab
cd kafka-redis-lab

docker compose up -d                  # Kafka :9092 + Redis :6380 (required)
docker compose --profile ui up -d     # add Kafka UI :8081 and RedisInsight :5540
docker compose ps                     # wait until kafka and redis are (healthy)
```

`docker-compose.yml` configures a single-node Kafka with 3 listeners:

```yaml
KAFKA_PROCESS_ROLES: broker,controller          # KRaft: no ZooKeeper
KAFKA_LISTENERS: INTERNAL://:29092,EXTERNAL://:9092,CONTROLLER://:9093
KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka:29092,EXTERNAL://localhost:9092
KAFKA_NUM_PARTITIONS: 3                          # auto-created topics get 3 partitions
KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1        # only one broker
```

- `INTERNAL` is used inside the Docker network (Kafka UI connects to `kafka:29092`).
- `EXTERNAL` advertises `localhost:9092` to the app running on the host.
- `CONTROLLER` is KRaft's internal channel.

## Step 2 — Run the lab application

**Option A — JDK 21 and Maven installed:**

```bash
mvn spring-boot:run          # http://localhost:8080
```

**Option B — no JDK, run Maven in a container** (host networking keeps `localhost:9092` and `localhost:6380` valid):

```bash
docker run -d --name lab-app --network host \
  -v "$PWD":/app -v lab-m2:/root/.m2 -w /app \
  maven:3.9-eclipse-temurin-21 mvn -q -DskipTests spring-boot:run

# wait for the app
until curl -s -o /dev/null localhost:8080/api/logs; do sleep 3; done; echo "app ready"
```

On startup `KafkaAdmin` creates every lab topic (`lab.basic`, `lab.orders`, `lab.retry`, `lab.retry.DLT`, `lab.compacted`…) with the partition counts declared in `KafkaConfig`.

## Step 3 — Open the observation tools

**Swagger UI** — `http://localhost:8080/swagger-ui.html` lists every endpoint grouped as Kafka / Redis / Combo / Logs; *Try it out* works as an alternative to curl.

![Swagger UI of the lab: Combo, Kafka, Logs and Redis endpoint groups](/images/ui/sw-overview.png "Swagger UI — every case can be called from the browser")

**Kafka UI** — `http://localhost:8081`. The *Brokers* page shows the `lab` cluster with a single broker; *Topics* lists the `lab.*` topics the app created, with partition and message counts.

![Kafka UI: Brokers page of the lab cluster](/images/ui/ku-brokers.png "Kafka UI — a single KRaft broker")

![Kafka UI: lab.* topics with partitions, message counts and sizes](/images/ui/ku-topics.png "Kafka UI — topic list after running the cases")

**RedisInsight** — `http://localhost:5540`. Accept the terms on first use, then *Add database*: host `redis`, port `6379` (RedisInsight shares the Docker network with Redis). All lab keys start with `lab:` so they appear as a tree.

![RedisInsight: lab:* key tree (analytics, cache, hash, list, stream…)](/images/ui/ri-tree.png "RedisInsight — lab keys grouped by prefix")

## Step 4 — Trigger your first case and read the log

```bash
curl -X POST 'localhost:8080/api/kafka/k01/basic?message=hello Kafka'
curl 'localhost:8080/api/logs?channel=kafka.k01'
```

Lab conventions:

- **The response of a request** = what the *producer* side knows (topic, partition, offset just written…).
- **`/api/logs?channel=...`** = what the *consumer* side processed. `channel` is a **prefix**: `kafka` returns every Kafka log, `kafka.k08` only K08, `redis.r14` only R14.
- Redis "demo" cases return a **Trace**: the equivalent Redis commands and the result of each step — read it like a `redis-cli` session.

## Step 5 — Clean up

```bash
curl -X DELETE localhost:8080/api/logs                             # clear the log
curl -X DELETE 'localhost:8080/api/redis/r20/keys?pattern=lab:*'   # delete lab:* keys with SCAN + UNLINK
docker compose --profile ui down                                   # stop containers, KEEP data
docker compose --profile ui down -v                                # stop and DELETE Kafka/Redis volumes
```

## Troubleshooting

| Symptom | Cause & fix |
|---|---|
| App cannot connect to Redis | The lab's Redis is on port **6380**, not 6379. Override with `REDIS_PORT` if needed. |
| A topic has a different partition count than the lesson (e.g. `lab.retry` has 3) | Old Kafka volume from an earlier lab version: the topic already exists, so `KafkaAdmin` does not recreate it. Use a clean volume (`docker compose down -v`, or `docker compose -p <other-name> up -d` to keep the old one). |
| Cannot delete `.kafka-streams` after running the app in Docker | The folder was created by the container (root). Remove it with `docker run --rm -v "$PWD":/app alpine rm -rf /app/.kafka-streams`. |
| Log is empty right after calling the API | Consumers are asynchronous — wait 1–2 s (some cases such as retry or nack need 5–10 s) and call `/api/logs` again. |

## Exercises

1. Start the lab, open all three tools (Swagger, Kafka UI, RedisInsight) and take a screenshot of your topic list. Compared with the lesson image, do `lab.orders` and `lab.compacted` have the same partition counts?
2. Call `GET /api/kafka/containers` and count the listener containers. Which one is `running: false`? (Hint: `k18-partition0` has `autoStartup = false`.)
3. Call `GET /api/kafka/k16/groups` and list the consumer groups. Why is there a group named like `lab-compacted-<uuid>`?

```quiz
[
  {"q": "Why is the lab's Redis mapped to port 6380?", "options": ["Redis 7.4 changed the default port", "To avoid clashing with a local Redis on 6379", "Because Kafka already uses 6379", "RedisInsight requires it"], "answer": 1, "explain": "docker-compose maps 6380:6379 to avoid conflicts with a Redis already installed on the machine."},
  {"q": "What does it mean that Kafka runs in KRaft mode?", "options": ["ZooKeeper elects the leader", "Kafka manages metadata with its own controller quorum, no ZooKeeper", "Only one topic is supported", "Transactions are not supported"], "answer": 1, "explain": "KRaft replaces ZooKeeper with Kafka's own Raft quorum; the lab node is both broker and controller."},
  {"q": "Which endpoint shows what the consumer side of K08 did?", "options": ["GET /api/kafka/k08", "GET /api/logs?channel=kafka.k08", "GET /actuator/kafka", "GET /api/kafka/containers"], "answer": 1, "explain": "LabLog writes per channel; the channel is a prefix, so kafka.k08 filters K08 only."},
  {"q": "Which address should RedisInsight (running in Docker) use to reach Redis?", "options": ["localhost:6380", "redis:6379", "localhost:6379", "kafka:29092"], "answer": 1, "explain": "RedisInsight is on the same Docker network as the redis service, so it uses the service name and internal port 6379."}
]
```
