---
objectives:
  - Hiểu khóa học được tổ chức thế nào và vì sao học Kafka cùng Redis qua một phòng lab
  - Dựng được môi trường Kafka 4.1 (KRaft), Redis 7.4, Kafka UI, RedisInsight bằng Docker Compose
  - Chạy ứng dụng Spring Boot của lab (có hoặc không có JDK 21 trên máy)
  - Biết cách kích hoạt một case, đọc log phía consumer và dọn dữ liệu sau khi thử
---

## Khóa học này dạy gì?

**Kafka** và **Redis** là hai "viên gạch" xuất hiện trong gần như mọi hệ thống backend hiện đại, nhưng giải hai bài toán rất khác nhau:

| | Kafka | Redis |
|---|---|---|
| Bản chất | Event log phân tán, bền vững, ghi nối (append-only) | Kho dữ liệu key–value trong RAM với nhiều cấu trúc dữ liệu |
| Câu hỏi trả lời | "Chuyện gì đã xảy ra, theo thứ tự nào?" | "Giá trị hiện tại là gì?" (và trả lời trong < 1 ms) |
| Dùng cho | Giao tiếp giữa service, event sourcing, xử lý luồng, tích hợp dữ liệu | Cache, session, bộ đếm, bảng xếp hạng, rate limit, khoá phân tán |

Khóa học đi theo 4 cấp độ: **Nền tảng → Trung cấp → Nâng cao → Thực chiến**. Mỗi bài gắn với một hoặc vài **case** trong phòng lab [kafka-redis-lab](https://github.com/vuvanthanhtb/kafka-redis-lab): `K01…K18` cho Kafka, `R01…R20` cho Redis, `C01…C03` cho các tình huống kết hợp. Bạn đọc lý thuyết, chạy đúng lệnh trong bài, rồi **so kết quả của mình với hình ảnh trong bài**.

> Mỗi bài có ba loại hình: **Sơ đồ** (giải thích khái niệm), **Kết quả lab** (request, response và log phía consumer khi chạy case) và **Ảnh giao diện** (Kafka UI, RedisInsight, Swagger). Bấm vào ảnh để xem kích thước đầy đủ.

## Kiến trúc phòng lab

![Kiến trúc phòng lab: trình duyệt gọi REST vào app Spring Boot; app nói chuyện với Kafka và Redis chạy trong Docker](/images/diagrams/lab-architecture.svg "Kiến trúc kafka-redis-lab")

- **Kafka 4.1.1** chạy chế độ **KRaft**: một node vừa là broker vừa là controller, không còn ZooKeeper. Ứng dụng kết nối qua `localhost:9092`.
- **Redis 7.4** được map ra cổng **6380** (để không đụng Redis có sẵn trên máy ở 6379), bật AOF và `notify-keyspace-events Ex` (dùng ở bài sự kiện hết hạn).
- **Ứng dụng Spring Boot 4.1** (Java 21, virtual thread) ở cổng **8080**. Mỗi case là một class riêng (`K08RetryDltCase`, `R17LuaFlashSaleCase`…), kích hoạt bằng REST.
- **LabLog**: mọi consumer/listener ghi kết quả vào một nhật ký trong bộ nhớ, đọc bằng `GET /api/logs?channel=...`. Đây là "cửa sổ" để bạn thấy phía consumer đã làm gì.
- **Kafka UI (kafbat)** ở `:8081` và **RedisInsight** ở `:5540` để quan sát trực quan.

## Bước 1 — Lấy mã nguồn và chạy hạ tầng

```bash
git clone https://github.com/vuvanthanhtb/kafka-redis-lab
cd kafka-redis-lab

docker compose up -d                  # Kafka :9092 + Redis :6380 (bắt buộc)
docker compose --profile ui up -d     # thêm Kafka UI :8081 và RedisInsight :5540
docker compose ps                     # chờ kafka, redis ở trạng thái (healthy)
```

`docker-compose.yml` cấu hình Kafka một node với 3 listener:

```yaml
KAFKA_PROCESS_ROLES: broker,controller          # KRaft: không cần ZooKeeper
KAFKA_LISTENERS: INTERNAL://:29092,EXTERNAL://:9092,CONTROLLER://:9093
KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka:29092,EXTERNAL://localhost:9092
KAFKA_NUM_PARTITIONS: 3                          # topic tự tạo mặc định 3 partition
KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1        # chỉ có 1 broker
```

- `INTERNAL` dùng trong mạng Docker (Kafka UI gọi `kafka:29092`).
- `EXTERNAL` quảng bá `localhost:9092` cho ứng dụng chạy trên máy host.
- `CONTROLLER` là kênh nội bộ của KRaft.

## Bước 2 — Chạy ứng dụng lab

**Cách A — máy có JDK 21 và Maven:**

```bash
mvn spring-boot:run          # http://localhost:8080
```

**Cách B — không cài JDK, chạy Maven trong container** (dùng mạng host để `localhost:9092` và `localhost:6380` vẫn đúng):

```bash
docker run -d --name lab-app --network host \
  -v "$PWD":/app -v lab-m2:/root/.m2 -w /app \
  maven:3.9-eclipse-temurin-21 mvn -q -DskipTests spring-boot:run

# chờ app lên
until curl -s -o /dev/null localhost:8080/api/logs; do sleep 3; done; echo "app ready"
```

Khi app khởi động, `KafkaAdmin` tự tạo toàn bộ topic của lab (`lab.basic`, `lab.orders`, `lab.retry`, `lab.retry.DLT`, `lab.compacted`…) với đúng số partition khai báo trong `KafkaConfig`.

## Bước 3 — Mở các công cụ quan sát

**Swagger UI** — `http://localhost:8080/swagger-ui.html` liệt kê mọi endpoint theo nhóm Kafka / Redis / Combo / Logs; có thể bấm *Try it out* thay cho curl.

![Swagger UI của lab: các nhóm endpoint Combo, Kafka, Logs, Redis](/images/ui/sw-overview.png "Swagger UI — mọi case đều gọi được từ trình duyệt")

**Kafka UI** — `http://localhost:8081`. Trang *Brokers* cho thấy cluster `lab` có một broker; trang *Topics* liệt kê các topic `lab.*` mà app vừa tạo, kèm số partition và số message.

![Kafka UI: trang Brokers của cluster lab](/images/ui/ku-brokers.png "Kafka UI — một broker KRaft duy nhất")

![Kafka UI: danh sách topic lab.* với số partition, số message, dung lượng](/images/ui/ku-topics.png "Kafka UI — danh sách topic sau khi chạy các case")

**RedisInsight** — `http://localhost:5540`. Lần đầu cần chấp nhận điều khoản rồi *Add database*: host `redis`, port `6379` (vì RedisInsight nằm cùng mạng Docker với Redis). Toàn bộ key của lab có tiền tố `lab:` nên hiển thị thành cây thư mục.

![RedisInsight: cây key lab:* (analytics, cache, hash, list, stream…)](/images/ui/ri-tree.png "RedisInsight — key của lab nhóm theo tiền tố")

## Bước 4 — Kích hoạt case đầu tiên và đọc log

```bash
curl -X POST 'localhost:8080/api/kafka/k01/basic?message=xin chào Kafka'
curl 'localhost:8080/api/logs?channel=kafka.k01'
```

Quy ước của lab:

- **Response của request** = những gì phía *producer* biết (topic, partition, offset vừa ghi…).
- **`/api/logs?channel=...`** = những gì phía *consumer* đã xử lý. `channel` là **tiền tố**: `kafka` lấy mọi log Kafka, `kafka.k08` chỉ lấy K08, `redis.r14` chỉ lấy R14.
- Các case Redis dạng "demo" trả về một **Trace**: danh sách lệnh Redis tương đương và kết quả từng bước — đọc như đang gõ `redis-cli`.

## Bước 5 — Dọn dẹp

```bash
curl -X DELETE localhost:8080/api/logs                         # xoá nhật ký
curl -X DELETE 'localhost:8080/api/redis/r20/keys?pattern=lab:*'   # xoá key lab:* bằng SCAN + UNLINK
docker compose --profile ui down                               # dừng container, GIỮ dữ liệu
docker compose --profile ui down -v                            # dừng và XOÁ volume Kafka/Redis
```

## Xử lý sự cố thường gặp

| Hiện tượng | Nguyên nhân & cách xử lý |
|---|---|
| App không kết nối Redis | Redis của lab ở cổng **6380**, không phải 6379. Đổi bằng biến `REDIS_PORT` nếu cần. |
| Topic có số partition khác bài học (vd. `lab.retry` có 3 partition) | Volume Kafka cũ từ phiên bản lab trước: topic đã tồn tại nên `KafkaAdmin` không tạo lại. Chạy lab với volume sạch (`docker compose down -v`, hoặc `docker compose -p <tên-khác> up -d` để giữ volume cũ). |
| Chạy app trong Docker xong không xoá được thư mục `.kafka-streams` | Thư mục do container (root) tạo. Xoá bằng `docker run --rm -v "$PWD":/app alpine rm -rf /app/.kafka-streams`. |
| Log trống ngay sau khi gọi API | Consumer xử lý bất đồng bộ — chờ 1–2 giây (một số case như retry, nack cần 5–10 giây) rồi gọi lại `/api/logs`. |

## Bài tập

1. Dựng lab, mở đủ 3 công cụ (Swagger, Kafka UI, RedisInsight) và chụp lại màn hình danh sách topic của bạn. So với ảnh trong bài: số partition của `lab.orders`, `lab.compacted` có giống không?
2. Gọi `GET /api/kafka/containers` và đếm xem lab có bao nhiêu listener container. Container nào đang `running: false`? (Gợi ý: `k18-partition0` có `autoStartup = false`.)
3. Gọi `GET /api/kafka/k16/groups`: liệt kê các consumer group. Vì sao có group tên dạng `lab-compacted-<uuid>`?

```quiz
[
  {"q": "Vì sao Redis của lab được map ra cổng 6380?", "options": ["Vì Redis 7.4 đổi cổng mặc định", "Để không đụng Redis có sẵn trên máy ở cổng 6379", "Vì Kafka đã dùng 6379", "Vì RedisInsight yêu cầu"], "answer": 1, "explain": "docker-compose map 6380:6379 để tránh xung đột với Redis cài sẵn trên máy."},
  {"q": "Kafka trong lab chạy chế độ KRaft nghĩa là gì?", "options": ["Dùng ZooKeeper để bầu leader", "Kafka tự quản lý metadata bằng controller nội bộ, không cần ZooKeeper", "Chỉ chạy được một topic", "Không hỗ trợ transaction"], "answer": 1, "explain": "KRaft thay ZooKeeper bằng Raft quorum của chính Kafka; node trong lab vừa là broker vừa là controller."},
  {"q": "Muốn xem phía consumer của case K08 đã làm gì, gọi endpoint nào?", "options": ["GET /api/kafka/k08", "GET /api/logs?channel=kafka.k08", "GET /actuator/kafka", "GET /api/kafka/containers"], "answer": 1, "explain": "LabLog ghi theo channel; channel là tiền tố nên kafka.k08 chỉ lọc log của K08."},
  {"q": "RedisInsight (chạy trong Docker) nên kết nối Redis bằng địa chỉ nào?", "options": ["localhost:6380", "redis:6379", "localhost:6379", "kafka:29092"], "answer": 1, "explain": "RedisInsight cùng mạng Docker với service redis nên dùng tên service và cổng nội bộ 6379."}
]
```
