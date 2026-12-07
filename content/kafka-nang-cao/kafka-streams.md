---
objectives:
  - Hiểu Kafka Streams: thư viện xử lý luồng chạy ngay trong ứng dụng, không cần cluster riêng
  - Đọc một topology: stream → flatMapValues → filter → groupBy → count → to (case K15)
  - Biết state store, changelog topic, repartition topic và Interactive Query
---

## Kafka Streams là gì?

Kafka Streams là **thư viện Java** (không phải server) để biến đổi luồng sự kiện: lọc, map, join, gom nhóm, đếm theo cửa sổ thời gian… Mỗi instance ứng dụng là một consumer + producer; trạng thái (bộ đếm, bảng join) lưu trong **state store** cục bộ (RocksDB) và được sao lưu vào một **changelog topic** để khôi phục khi instance chết.

![Topology word count: lab.streams.text → flatMapValues → filter → groupBy (repartition) → count (state store + changelog) → lab.streams.wordcount](/images/diagrams/kafka-streams.svg "Topology đếm từ của K15")

## Topology trong lab

```java
@Bean
KStream<String, String> wordCountStream(StreamsBuilder builder) {
    KStream<String, String> text = builder.stream(STREAMS_TEXT, Consumed.with(Serdes.String(), Serdes.String()));
    text.flatMapValues(line -> Arrays.asList(line.toLowerCase().split("[^\\p{L}\\p{N}]+")))  // tách từ, giữ dấu tiếng Việt
        .filter((key, word) -> !word.isBlank())
        .groupBy((key, word) -> word, Grouped.with(Serdes.String(), Serdes.String()))       // đổi key = từ → repartition
        .count(Materialized.<String, Long, KeyValueStore<Bytes, byte[]>>as("word-counts")  // state store
                .withKeySerde(Serdes.String()).withValueSerde(Serdes.Long()))
        .toStream()
        .to(STREAMS_COUNTS, Produced.with(Serdes.String(), Serdes.Long()));
    return text;
}
```

- `\p{L}` khớp mọi chữ cái Unicode nên "đếm", "từ", "bền" được giữ nguyên.
- `groupBy` **đổi key** → Streams ghi dữ liệu sang topic nội bộ `...-word-counts-repartition` để mọi bản ghi cùng từ về cùng partition, rồi mới đếm.
- `count` tạo `KTable<String, Long>`; mỗi thay đổi được đẩy ra `lab.streams.wordcount` (lab đặt `statestore.cache.max.bytes: 0` để thấy từng cập nhật thay vì gom).

Lab còn đọc **trực tiếp state store** (Interactive Query) — không cần đọc topic output:

```java
ReadOnlyKeyValueStore<String, Long> store = streams.store(
        StoreQueryParameters.fromNameAndType("word-counts", QueryableStoreTypes.keyValueStore()));
```

## Chạy lab

```bash
curl -X POST 'localhost:8080/api/kafka/k15/text?text=Kafka Streams đếm từ, Kafka đếm từng từ một'
curl -X POST 'localhost:8080/api/kafka/k15/text?text=Redis nhanh, Kafka bền, Kafka và Redis là bộ đôi'
sleep 3
curl 'localhost:8080/api/kafka/k15/counts?top=8'
curl 'localhost:8080/api/logs?channel=kafka.k15'
```

![Kết quả K15: state RUNNING, 13 từ khác nhau, top kafka=4, redis=2, từ=2, đếm=2; log cập nhật từng từ 'kafka'=1..4](/images/results/K15.png "K15 — bộ đếm từ cập nhật theo từng câu")

- Câu 1 có "kafka" ×2, "đếm" ×2, "từ" ×2 (và "từng" là từ khác). Câu 2 thêm "kafka" ×2, "redis" ×2.
- Interactive Query: `state = RUNNING`, **13** từ khác nhau, top: `kafka = 4`, `redis = 2`, `từ = 2`, `đếm = 2`.
- Log từ topic output cho thấy **mỗi lần tăng** là một bản ghi mới: `'kafka' = 1`, `= 2`, `= 3`, `= 4`. Topic output là *changelog* của bảng đếm — consumer chỉ cần giá trị mới nhất mỗi key.

Trên Kafka UI, `lab.streams.wordcount` có 19 bản ghi (mỗi lần cập nhật một bản), key là từ. Cột value hiện ký tự lạ vì value là số `Long` 8 byte, trong khi Kafka UI mặc định đọc thành chuỗi — chọn *Value Serde → Int64* để xem số đếm:

![Kafka UI: topic lab.streams.wordcount với 19 bản ghi, key là từ (kafka, redis, bền, đôi…), value nhị phân Long](/images/ui/ku-wordcount.png "lab.streams.wordcount — luồng cập nhật của bảng đếm")

Đồng thời sẽ xuất hiện hai topic nội bộ do Streams tạo (xem `GET /api/kafka/k16/topics`): `kafka-redis-lab-streams-word-counts-changelog` và `kafka-redis-lab-streams-word-counts-repartition`.

## KStream và KTable

| | KStream | KTable |
|---|---|---|
| Ý nghĩa | Chuỗi **sự kiện** (mỗi bản ghi là một việc đã xảy ra) | **Trạng thái hiện tại** theo key (bản ghi mới ghi đè cũ) |
| Ví dụ | Mỗi câu văn gửi vào | Số lần xuất hiện của mỗi từ |
| Topic phù hợp | retention theo thời gian | **compacted** (bài tiếp) |

## Bài tập

1. Thêm `.filter((k, w) -> w.length() > 2)` để bỏ từ ngắn. Chạy lại và so `distinctWords`.
2. Đổi sang đếm theo **cửa sổ 1 phút**: `groupBy(...).windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(1))).count()`.
3. Dừng app giữa chừng rồi bật lại: số đếm có mất không? Nhờ cơ chế nào?

```quiz
[
  {"q": "Kafka Streams chạy ở đâu?", "options": ["Trên broker Kafka", "Trong chính ứng dụng Java của bạn (là thư viện)", "Trên cluster Flink", "Trong Redis"], "answer": 1, "explain": "Không cần cluster xử lý riêng."},
  {"q": "Vì sao groupBy tạo topic repartition?", "options": ["Để nén dữ liệu", "Vì key đổi thành từ; cần đưa bản ghi cùng key về cùng partition trước khi đếm", "Để làm DLT", "Để lưu offset"], "answer": 1, "explain": "Đếm theo key đòi hỏi mọi bản ghi của key ở cùng một task."},
  {"q": "State store được bảo vệ khỏi mất mát nhờ?", "options": ["Redis", "Changelog topic trên Kafka", "Ổ đĩa RAID", "Không được bảo vệ"], "answer": 1, "explain": "Instance mới khôi phục store bằng cách đọc lại changelog."},
  {"q": "Interactive Query cho phép?", "options": ["Gửi SQL tới Kafka", "Đọc trực tiếp state store cục bộ của ứng dụng Streams", "Xoá topic", "Đổi offset"], "answer": 1, "explain": "K15 dùng nó để lấy top từ mà không đọc topic output."}
]
```
