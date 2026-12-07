---
objectives:
  - Phân biệt hai mô hình: chia tải trong một group (competing consumers) và broadcast giữa nhiều group (pub-sub)
  - Đọc được phân bổ partition → consumer trên Kafka UI (case K05)
  - Dùng batch listener để nhận cả lô bản ghi trong một lần poll và hiểu max.poll.records (case K06)
---

## Một topic, nhiều cách tiêu thụ

Kafka không có khái niệm "queue" và "topic" riêng như JMS. Cùng một topic, bạn có cả hai hành vi chỉ bằng cách chọn `group.id`:

- **Cùng group** → các consumer **chia nhau partition**: mỗi message chỉ được một consumer trong group xử lý (load balancing).
- **Khác group** → mỗi group có offset riêng nên **mỗi group nhận đủ mọi message** (publish–subscribe).

![Group A 3 consumer chia nhau 3 partition; group B 1 consumer đọc cả 3](/images/diagrams/kafka-consumer-groups.svg "Chia tải trong group, broadcast giữa các group")

## Case K05 — chia tải và broadcast

```java
@KafkaListener(id = "k05-group-a", topics = BROADCAST, groupId = "lab-broadcast-a", concurrency = "3")
public void groupA(String msg, @Header(KafkaHeaders.RECEIVED_PARTITION) int partition) { ... }

@KafkaListener(id = "k05-group-b", topics = BROADCAST, groupId = "lab-broadcast-b")
public void groupB(String msg, @Header(KafkaHeaders.RECEIVED_PARTITION) int partition) { ... }
```

```bash
curl -X POST 'localhost:8080/api/kafka/k05/broadcast?count=9'
sleep 2
curl 'localhost:8080/api/logs?channel=kafka.k05'
```

![Kết quả K05: group A — 3 luồng kafka-27/28/29 mỗi luồng một partition; group B — một luồng kafka-26 nhận đủ 9](/images/results/K05.png "K05 — 9 message: group A chia nhau, group B nhận đủ")

Phân tích log:

- **Group A** có 3 luồng: `kafka-27` chỉ nhận từ partition 0 (msg-1, msg-4), `kafka-28` chỉ partition 1 (msg-0, 7, 8), `kafka-29` chỉ partition 2 (msg-2, 3, 5, 6). Tổng 9 — không trùng, không sót.
- **Group B** chỉ có `kafka-26` nhưng nhận **đủ 9/9** message, đọc lần lượt partition 0 → 1 → 2. Thứ tự giữa các partition không được đảm bảo.
- Số message mỗi partition không đều (2/3/4) vì key `key-0…key-8` hash không đều — giống K02.

Kafka UI cho thấy rõ sự khác biệt ở trang *Consumers*:

![Kafka UI: lab-broadcast-a — 3 member, mỗi partition một consumer ID](/images/ui/ku-group-broadcast-a.png "lab-broadcast-a: 3 member chia 3 partition")

![Kafka UI: lab-broadcast-b — 1 member giữ cả 3 partition](/images/ui/ku-group-broadcast-b.png "lab-broadcast-b: 1 member giữ cả 3 partition")

![Kafka UI: danh sách consumer group của lab](/images/ui/ku-groups.png "Danh sách consumer group — mỗi case một group")

> **Rebalance:** khi một consumer vào/ra group (deploy, crash, scale), group coordinator chia lại partition. Trong lúc rebalance group tạm dừng xử lý. Số consumer **lớn hơn** số partition thì phần dư ngồi chơi — số partition là giới hạn song song của một group.

## Case K06 — batch listener

Mặc định listener nhận **từng bản ghi**. Với tác vụ có chi phí cố định cao (ghi DB hàng loạt, gọi API bulk, pipeline Redis), nhận **cả lô** trong một lần poll hiệu quả hơn nhiều.

```java
@KafkaListener(id = "k06-batch", topics = BATCH, groupId = "lab-batch", batch = "true",
        properties = {"max.poll.records=50", "fetch.min.bytes=10000", "fetch.max.wait.ms=300"})
public void onBatch(List<ConsumerRecord<String, Object>> records) {
    Map<Integer, Long> perPartition = records.stream()
            .collect(Collectors.groupingBy(ConsumerRecord::partition, TreeMap::new, Collectors.counting()));
    log.add("kafka.k06", "lô %d bản ghi, theo partition %s", records.size(), perPartition);
}
```

- `max.poll.records=50` — mỗi lần `poll()` trả về tối đa 50 bản ghi.
- `fetch.min.bytes=10000` + `fetch.max.wait.ms=300` — broker chờ gom đủ ~10 KB (hoặc tối đa 300 ms) mới trả về, giúp lô đầy hơn.

```bash
curl -X POST 'localhost:8080/api/kafka/k06/batch?count=300'
sleep 2
curl 'localhost:8080/api/logs?channel=kafka.k06'
```

![Kết quả K06: 6 lô × 50 bản ghi; lô chứa bản ghi từ 1 hoặc 2 partition](/images/results/K06.png "K06 — 300 bản ghi thành 6 lô 50")

- 300 bản ghi → **6 lô × 50**, đúng `max.poll.records`.
- Một lô có thể chứa bản ghi của **nhiều partition** (`{0=48, 1=2}`) — vì listener này dùng 1 consumer giữ cả 3 partition. Nếu xử lý cần thứ tự theo key, hãy nhóm theo partition/key bên trong lô.
- Offset của cả lô được commit **sau khi** phương thức trả về. Lỗi giữa lô → mặc định cả lô được giao lại (có thể dùng `BatchListenerFailedException` để chỉ rõ bản ghi hỏng).

![Kafka UI: Overview topic lab.batch — 300 message trên 3 partition](/images/ui/ku-batch-overview.png "lab.batch — 300 message phân bố trên 3 partition")

## Bài tập

1. Đổi `concurrency` của group A thành `5` (sửa code rồi chạy lại). Kafka UI hiển thị bao nhiêu member? Bao nhiêu member không có partition?
2. Gửi `count=1000` cho K06 và đếm số lô. Thử đổi `max.poll.records=200`.
3. Giả sử bạn có service gửi email và service ghi audit log, cả hai cần mọi sự kiện `order-created`. Chúng nên dùng chung hay khác `group.id`? Còn 3 instance của service gửi email thì sao?

```quiz
[
  {"q": "Hai service muốn cùng nhận MỌI message của một topic. Cấu hình thế nào?", "options": ["Dùng chung group.id", "Dùng hai group.id khác nhau", "Tạo hai topic", "Đặt concurrency=2"], "answer": 1, "explain": "Mỗi group có offset riêng nên nhận đủ mọi message."},
  {"q": "Group có 5 consumer đọc topic 3 partition. Điều gì xảy ra?", "options": ["Mỗi partition chia cho 5 consumer", "3 consumer có partition, 2 consumer rảnh", "Kafka tự tạo thêm 2 partition", "Lỗi cấu hình"], "answer": 1, "explain": "Một partition chỉ thuộc một consumer trong group."},
  {"q": "max.poll.records=50 trong K06 có tác dụng gì?", "options": ["Giới hạn 50 message mỗi giây", "Mỗi lần poll trả tối đa 50 bản ghi → lô tối đa 50", "Giữ 50 message trong bộ nhớ", "Chỉ đọc 50 message đầu topic"], "answer": 1, "explain": "300 bản ghi nên ra đúng 6 lô 50."},
  {"q": "Rebalance xảy ra khi nào?", "options": ["Mỗi lần gửi message", "Khi consumer vào/ra group hoặc số partition thay đổi", "Mỗi 5 giây", "Khi offset được commit"], "answer": 1, "explain": "Coordinator chia lại partition cho các thành viên hiện có."}
]
```
