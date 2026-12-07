---
objectives:
  - Phân biệt 4 kiểu gửi: đồng bộ, bất đồng bộ có callback, fire-and-forget, chỉ định partition/timestamp
  - Hiểu đánh đổi giữa độ trễ, thông lượng và khả năng phát hiện lỗi của từng kiểu (case K03)
  - Gắn metadata bằng header (trace-id, tenant) theo hai cách: ProducerRecord và MessageBuilder (case K04)
---

## Producer làm gì khi bạn gọi `send()`?

`KafkaTemplate.send()` **không** gửi ngay lên mạng. Bản ghi đi qua serializer → partitioner → được xếp vào **batch** của partition tương ứng trong bộ đệm; một luồng nền (`kafka-producer-network-thread`) gom batch và gửi khi batch đầy (`batch.size`) hoặc hết `linger.ms` (lab đặt `5 ms`). Vì vậy `send()` luôn trả về một `CompletableFuture` — cách bạn xử lý future quyết định kiểu gửi.

## Case K03 — bốn kiểu gửi

```java
switch (mode) {
    case "sync" -> out.put("metadata",
            KafkaSupport.meta(kafka.send(BASIC, "sync", message).get(10, TimeUnit.SECONDS)));
    case "async" -> kafka.send(BASIC, "async", message).whenComplete((r, ex) -> {
            if (ex != null) log.add("kafka.k03", "gửi lỗi: %s", ex.getMessage());
            else log.add("kafka.k03", "callback: đã ghi vào partition %d offset %d", ...);
        });
    case "fire-and-forget" -> kafka.send(BASIC, message);
    case "partition" -> {
        var record = new ProducerRecord<String, Object>(BASIC, p, System.currentTimeMillis() - 60_000,
                "pinned", message);
        out.put("metadata", KafkaSupport.meta(kafka.send(record).get(10, TimeUnit.SECONDS)));
    }
}
```

```bash
for m in sync async fire-and-forget partition; do
  curl -s -X POST "localhost:8080/api/kafka/k03/send?mode=$m&message=hello-$m"; echo
done
curl 'localhost:8080/api/logs?channel=kafka.k0'      # tiền tố "kafka.k0" lấy cả k01 và k03
```

![Kết quả K03: sync 7032µs, async 280µs, fire-and-forget 69µs, partition 4874µs; callback ghi partition 2 offset 4](/images/results/K03.png "K03 — thời gian chờ của từng kiểu gửi")

| Kiểu | `elapsedMicros` | Biết lỗi không? | Khi nào dùng |
|---|---|---|---|
| `sync` (`.get()`) | ~7 000 µs | Có, ngay tại chỗ (exception) | Cần chắc chắn đã ghi trước khi trả lời người dùng; số lượng ít |
| `async` (callback) | ~280 µs | Có, trong callback (luồng producer) | Mặc định cho hầu hết trường hợp: nhanh mà vẫn bắt được lỗi |
| `fire-and-forget` | ~69 µs | **Không** | Log, metric có thể mất vài bản |
| `partition` + timestamp | ~4 900 µs | Có | Cần ghi vào partition cụ thể, hoặc giữ timestamp gốc của sự kiện |

Quan sát thêm:

- Bản `sync` có key `"sync"`, bản `async` có key `"async"` → cùng rơi vào partition 2 ở lần chạy này; bản `partition` bị ép vào **partition 0, offset 0** với `timestamp` lùi 60 giây so với hiện tại.
- Callback của `async` chạy trên luồng `kafka-producer-network-thread` — **đừng làm việc nặng trong callback**, nó chặn luồng gửi của producer.
- Consumer K01 nhận đủ 4 message: kể cả fire-and-forget, vì broker vẫn hoạt động bình thường. Khác biệt chỉ lộ ra khi có lỗi.

## Header — metadata đi kèm message

Header là danh sách cặp `key → byte[]` đi cùng bản ghi, **không nằm trong payload**: phù hợp cho trace-id, tenant, phiên bản schema, thông tin định tuyến…

```java
// cách 1: ProducerRecord + header byte[]
var record = new ProducerRecord<String, Object>(HEADERS, "k1", message);
record.headers().add("trace-id", traceId.getBytes(StandardCharsets.UTF_8));
record.headers().add("tenant", tenant.getBytes(StandardCharsets.UTF_8));
kafka.send(record).get(10, TimeUnit.SECONDS);

// cách 2: Spring Message + MessageBuilder (header mapper tự chuyển đổi)
kafka.send(MessageBuilder.withPayload(message + " (qua MessageBuilder)")
        .setHeader(KafkaHeaders.TOPIC, HEADERS)
        .setHeader(KafkaHeaders.KEY, "k2")
        .setHeader("trace-id", traceId)
        .setHeader("tenant", tenant)
        .build());
```

```bash
curl -X POST 'localhost:8080/api/kafka/k04/headers?message=đơn hàng #1001&tenant=acme'
curl 'localhost:8080/api/logs?channel=kafka.k04'
```

![Kết quả K04: hai message cùng trace-id và tenant; bản MessageBuilder có thêm spring_json_header_types](/images/results/K04.png "K04 — header của hai cách gửi")

- Cả hai bản ghi mang cùng `trace-id` và `tenant=acme` → consumer có thể nối log của nhiều service theo trace-id.
- Bản gửi qua `MessageBuilder` có thêm header **`spring_json_header_types`**: Spring ghi lại kiểu Java của từng header để phía nhận chuyển về đúng kiểu (`String`). Nếu consumer không phải Spring, header này chỉ là dữ liệu thừa.

Trên Kafka UI, mở rộng một bản ghi của `lab.headers` → tab *Headers*:

![Kafka UI: tab Value của bản ghi lab.headers](/images/ui/ku-headers-detail.png "Kafka UI — chi tiết bản ghi, tab Headers")

## Bài tập

1. Dừng Kafka (`docker stop lab-kafka`) rồi gọi lần lượt 3 kiểu `sync`, `async`, `fire-and-forget`. Kiểu nào báo lỗi ngay, kiểu nào báo lỗi muộn (sau `delivery.timeout.ms` = 60 s), kiểu nào im lặng? Bật lại Kafka sau khi thử.
2. Sửa `linger.ms` trong `application.yml` thành `100` và đo lại `elapsedMicros` của `sync`. Giải thích.
3. Thiết kế bộ header chuẩn cho hệ thống của bạn (gợi ý: `trace-id`, `event-type`, `schema-version`, `source`).

```quiz
[
  {"q": "Kiểu gửi nào nhanh nhất nhưng không biết được lỗi?", "options": ["sync", "async + callback", "fire-and-forget", "chỉ định partition"], "answer": 2, "explain": "fire-and-forget bỏ qua future: không chờ và không có callback."},
  {"q": "Callback của gửi bất đồng bộ chạy trên luồng nào?", "options": ["Luồng HTTP của Tomcat", "Luồng mạng của producer (kafka-producer-network-thread)", "Luồng consumer", "Một luồng mới mỗi lần"], "answer": 1, "explain": "Vì vậy callback phải nhẹ, không chặn."},
  {"q": "Header phù hợp để chứa gì?", "options": ["Toàn bộ dữ liệu đơn hàng", "Metadata như trace-id, tenant, phiên bản schema", "Mật khẩu người dùng", "Offset của bản ghi"], "answer": 1, "explain": "Header là metadata tách khỏi payload, dùng cho định tuyến, truy vết."},
  {"q": "Vì sao bản ghi gửi bằng MessageBuilder có header spring_json_header_types?", "options": ["Do Kafka yêu cầu", "Spring ghi kiểu Java của các header để phía nhận chuyển đổi đúng", "Để nén dữ liệu", "Để mã hoá header"], "answer": 1, "explain": "DefaultKafkaHeaderMapper thêm header này khi ánh xạ header không phải byte[]."}
]
```
