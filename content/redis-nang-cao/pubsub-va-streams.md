---
objectives:
  - Dùng Redis Pub/Sub với kênh cố định và pattern; hiểu tính chất fire-and-forget (case R13)
  - Dùng Redis Streams: XADD, consumer group, XACK, Pending Entries List, XCLAIM (case R14)
  - So sánh Pub/Sub, Streams và Kafka để chọn đúng công cụ
---

## Hai mô hình nhắn tin trong Redis

![Pub/Sub: publisher → kênh → các subscriber đang online, không lưu; Streams: XADD vào log, consumer group đọc, XACK, PEL giữ message chưa ack](/images/diagrams/redis-pubsub-streams.svg "Pub/Sub và Streams")

| | Pub/Sub | Streams |
|---|---|---|
| Lưu message? | **Không** — gửi tới subscriber đang kết nối rồi quên | **Có** — log bền vững (theo AOF/RDB) |
| Subscriber offline | Mất message | Đọc tiếp từ vị trí cũ |
| Chia tải | Không — mọi subscriber đều nhận | Consumer group chia message giữa các consumer |
| Xác nhận | Không | `XACK`; chưa ack → nằm trong **PEL** |
| Dùng cho | Thông báo realtime, huỷ cache local, chat online | Hàng đợi việc, event log nhỏ, thay Kafka cho tải vừa |

## Pub/Sub — R13

```java
container.addMessageListener(chat, new ChannelTopic("lab:chat"));     // SUBSCRIBE lab:chat
container.addMessageListener(news, new PatternTopic("lab:news:*"));   // PSUBSCRIBE lab:news:*

Long receivers = redis.convertAndSend(channel, message);              // PUBLISH → số subscriber nhận được
```

```bash
curl -X POST 'localhost:8080/api/redis/r13/publish?channel=lab:chat&message=xin chào'
curl -X POST 'localhost:8080/api/redis/r13/publish?channel=lab:news:sport&message=goal!'
curl -X POST 'localhost:8080/api/redis/r13/publish?channel=lab:news:tech&message=Redis 8 ra mắt'
curl -X POST 'localhost:8080/api/redis/r13/publish?channel=lab:nobody&message=không ai nghe'
curl 'localhost:8080/api/logs?channel=redis.r13'
```

![Kết quả R13: lab:chat 1 receiver; lab:news:sport và lab:news:tech khớp pattern lab:news:*; lab:nobody 0 receiver — message mất](/images/results/R13.png "R13 — kênh, pattern và message không ai nhận")

- `lab:chat` → `receivers = 1`, listener `[chat]` nhận.
- `lab:news:sport`, `lab:news:tech` → cùng một listener `[news]` nhờ pattern `lab:news:*`; log ghi rõ pattern và kênh thật.
- `lab:nobody` → `receivers = 0`: **message đã mất**, không có cách nào lấy lại.

RedisInsight có tab *Pub/Sub* để subscribe (pattern `*`) và xem message trực tiếp — ảnh dưới chụp khi publish ba message thử vào `lab:chat`, `lab:news:sport`, `lab:news:tech`:

![RedisInsight: tab Pub/Sub, 3 message trên lab:news:tech, lab:chat, lab:news:sport](/images/ui/ri-pubsub.png "RedisInsight — theo dõi Pub/Sub")

## Streams — R14

Redis Streams là một **log ghi nối** với ID tăng dần (`<ms>-<seq>`) — giống Kafka thu nhỏ trong một key.

```java
// Producer: XADD lab:stream:orders MAXLEN ~ 1000 * orderId .. note ..
redis.opsForStream().add(StreamRecords.newRecord().in(STREAM).ofMap(Map.of("orderId", orderId, "note", note)),
        XAddOptions.maxlen(1000).approximateTrimming(true));

// Consumer: XREADGROUP GROUP order-workers worker-1 ... (StreamMessageListenerContainer, autoAck = false)
void onMessage(MapRecord<String, String, String> record) {
    if (record.getValue().getOrDefault("note", "").contains("fail")) return;   // lỗi → KHÔNG ack → ở lại PEL
    redis.opsForStream().acknowledge(STREAM, GROUP, record.getId());           // XACK
}

// Khôi phục: worker-2 nhận lại message pending quá lâu
redis.opsForStream().claim(STREAM, GROUP, "worker-2", Duration.ofMillis(minIdleMs), ids);  // XCLAIM
```

```bash
curl -X POST 'localhost:8080/api/redis/r14/stream?orderId=order-1&note=ok'
curl -X POST 'localhost:8080/api/redis/r14/stream?orderId=order-2&note=fail'
curl -X POST 'localhost:8080/api/redis/r14/stream?orderId=order-3&note=ok'
sleep 2
curl localhost:8080/api/redis/r14/stream                          # XLEN, XINFO GROUPS, XPENDING
curl -X POST 'localhost:8080/api/redis/r14/stream/claim?minIdleMs=1000'
curl localhost:8080/api/redis/r14/stream
curl 'localhost:8080/api/logs?channel=redis.r14'
```

![Kết quả R14: worker-1 XACK order-1, order-3; order-2 lỗi nằm trong PEL (pending 1); worker-2 XCLAIM order-2, xử lý lại, XACK; pending 0, consumers 2](/images/results/R14.png "R14 — consumer group, PEL và XCLAIM")

1. `worker-1` xử lý `order-1` → `XACK`, `order-3` → `XACK`.
2. `order-2` (note=fail) → **không ack** → `XINFO GROUPS` báo `pending = 1`, `XPENDING` cho biết consumer đang giữ và thời gian idle.
3. `claim?minIdleMs=1000` → `worker-2` **XCLAIM** `order-2`, xử lý lại và `XACK`.
4. Sau đó `pending = 0`, group có **2 consumer**. Không message nào bị mất dù worker-1 "gặp lỗi".

![RedisInsight: Stream lab:stream:orders với 3 entry orderId/note](/images/ui/ri-stream.png "RedisInsight — nội dung stream")

![RedisInsight: tab Consumer Groups của lab:stream:orders: group order-workers, 2 consumer, pending 0](/images/ui/ri-stream-groups.png "Sau XCLAIM: 2 consumer, không còn message pending")

> Redis 6.2+ có `XAUTOCLAIM` gộp "tìm pending quá hạn + claim" thành một lệnh. Đếm `deliveries` trong `XPENDING` để chuyển message lỗi lặp lại sang một stream "dead letter".

## Redis Streams hay Kafka?

| Tiêu chí | Redis Streams | Kafka |
|---|---|---|
| Dung lượng | Giới hạn bởi RAM | Ổ đĩa, TB dữ liệu |
| Thông lượng / mở rộng | Một key nằm trên **một** node | Partition trải trên nhiều broker |
| Lưu lâu dài, replay xa | Hạn chế (thường `MAXLEN`) | Retention ngày/tuần, compaction |
| Hệ sinh thái | Đơn giản, đã có Redis là dùng được | Connect, Streams, Schema Registry |
| Độ trễ | Rất thấp (< 1 ms) | Thấp (vài ms) |

Quy tắc thực dụng: hàng đợi việc nội bộ, tải vừa, đã có Redis → **Streams**. Luồng sự kiện là "xương sống" giữa nhiều hệ thống, cần lưu lâu và replay → **Kafka**.

## Bài tập

1. Dừng app (hoặc container listener), publish vào `lab:chat`, rồi bật lại. Message có tới không? Lặp lại với stream.
2. Thêm consumer `worker-3` cùng group: các message mới được chia thế nào?
3. Viết job định kỳ: message có `deliveries ≥ 3` → `XADD lab:stream:orders:dlq` rồi `XACK` ở stream gốc.

```quiz
[
  {"q": "PUBLISH trả về receivers = 0 nghĩa là?", "options": ["Lỗi Redis", "Không subscriber nào nhận, message đã mất", "Message đang chờ", "Message vào stream"], "answer": 1, "explain": "Pub/Sub không lưu message."},
  {"q": "PSUBSCRIBE lab:news:* nhận message từ kênh nào?", "options": ["Chỉ lab:news", "Mọi kênh bắt đầu bằng lab:news:", "Mọi kênh", "lab:chat"], "answer": 1, "explain": "Pattern kiểu glob."},
  {"q": "Message đã giao cho consumer nhưng chưa XACK nằm ở đâu?", "options": ["Bị xoá", "Pending Entries List (PEL) của group", "Kênh Pub/Sub", "DLT"], "answer": 1, "explain": "XPENDING liệt kê, XCLAIM chuyển chủ."},
  {"q": "Khi nào nên chọn Kafka thay vì Redis Streams?", "options": ["Hàng đợi nhỏ trong một service", "Luồng sự kiện lớn giữa nhiều hệ thống, cần lưu lâu và replay", "Khi cần độ trễ < 1ms", "Khi chỉ có Redis"], "answer": 1, "explain": "Kafka lưu trên đĩa, mở rộng theo partition."}
]
```
