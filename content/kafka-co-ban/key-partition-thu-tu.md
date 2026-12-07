---
objectives:
  - Hiểu cách Kafka chọn partition từ key và vì sao "cùng key → cùng partition"
  - Kiểm chứng thứ tự theo key khi consumer chạy song song (case K02, concurrency=3)
  - Biết gán partition thủ công không qua consumer group và điều khiển vòng đời listener (case K18)
---

## Key quyết định partition

Khi bản ghi có key, partitioner mặc định tính:

```text
partition = toPositive(murmur2(keyBytes)) % numPartitions
```

Hệ quả:

- **Cùng key → luôn cùng partition** (miễn số partition không đổi).
- Một partition chỉ được **một consumer trong group** đọc tại một thời điểm → các sự kiện cùng key được xử lý **tuần tự, đúng thứ tự**.
- Thêm partition cho topic đang chạy sẽ làm key "đổi chỗ" → thứ tự theo key bị phá trong giai đoạn chuyển tiếp. Hãy chọn số partition đủ lớn ngay từ đầu.

![4 khách hàng C1..C4 được hash vào partition 0 và 2; partition 1 trống](/images/diagrams/kafka-key-partition.svg "Key → partition: thứ tự trong partition, không có thứ tự giữa các partition")

## Case K02 — thứ tự theo khách hàng

```java
// gửi seq 1..5 cho mỗi khách C1..C4, key = customerId
futures.add(kafka.send(ORDERS, customer, event));

@KafkaListener(id = "k02-orders", topics = ORDERS, groupId = "lab-orders", concurrency = "3")
public void onOrder(OrderEvent order, @Header(KafkaHeaders.RECEIVED_KEY) String key, ...) {
    Integer prev = lastSeq.put(key, order.seq());
    boolean ok = prev == null || order.seq() > prev || order.seq() == 1;
    if (!ok) outOfOrder.incrementAndGet();
    log.add("kafka.k02", "%s seq=%d → partition %d offset %d %s", ...);
}
```

`concurrency = "3"` tạo **3 consumer** trong group `lab-orders`, mỗi consumer giữ một partition của `lab.orders` (3 partition). Listener kiểm tra `seq` của từng khách luôn tăng.

```bash
curl -X POST 'localhost:8080/api/kafka/k02/orders?customers=4&perCustomer=5'
sleep 2
curl localhost:8080/api/kafka/k02/stats
curl 'localhost:8080/api/logs?channel=kafka.k02&limit=20'
```

![Kết quả K02: C1, C3 → partition 0; C2, C4 → partition 2; outOfOrder = 0](/images/results/K02.png "K02 — 20 đơn, 4 khách, không có đơn nào sai thứ tự")

Phân tích:

- `partitionByCustomer = {C1: 0, C2: 2, C3: 0, C4: 2}` — hash của 4 key rơi vào partition 0 và 2; **partition 1 không nhận gì**. Đây là hiện tượng *lệch tải* (skew) thường gặp khi số key ít.
- Log cho thấy hai luồng `kafka-14` (partition 0) và `kafka-16` (partition 2) xử lý **xen kẽ nhau** — song song thật sự — nhưng với từng khách, `seq` vẫn 1 → 5 đúng thứ tự.
- `outOfOrder = 0`, `lastSeqByCustomer` của cả 4 khách đều là 5.

Trên Kafka UI, xem topic `lab.orders`: tab *Overview* cho thấy số message mỗi partition (partition 1 trống), tab *Messages* cho thấy cặp key/partition.

![Kafka UI: Overview của lab.orders theo partition](/images/ui/ku-orders-overview.png "lab.orders — phân bố message theo partition")

![Kafka UI: Messages của lab.orders, cột Key C1..C4 và Partition 0/2](/images/ui/ku-orders-messages.png "Cùng key luôn nằm cùng partition")

Ở trang *Consumers → lab-orders*, mở topic để thấy **mỗi partition do một consumer ID khác nhau giữ**:

![Kafka UI: consumer group lab-orders có 3 member, mỗi member một partition](/images/ui/ku-group-orders.png "Group lab-orders: 3 consumer ↔ 3 partition")

## Case K18 — gán partition thủ công

Không phải lúc nào cũng cần consumer group. Có khi bạn muốn **chỉ đọc partition 0, luôn từ offset 0** (công cụ kiểm tra, dựng lại state…). Khi đó dùng *manual assignment*: không rebalance, không chia tải.

```java
@KafkaListener(id = "k18-partition0", groupId = "lab-orders-p0", autoStartup = "false",
        topicPartitions = @TopicPartition(topic = ORDERS,
                partitionOffsets = @PartitionOffset(partition = "0", initialOffset = "0")))
public void onOrder(OrderEvent order, @Header(KafkaHeaders.OFFSET) long offset) { ... }
```

`autoStartup = "false"` nên container không tự chạy; lab mở REST để điều khiển vòng đời qua `KafkaListenerEndpointRegistry`:

```bash
curl localhost:8080/api/kafka/containers                         # liệt kê mọi container
curl -X POST localhost:8080/api/kafka/containers/k18-partition0/start
sleep 3
curl -X POST localhost:8080/api/kafka/containers/k18-partition0/pause
curl -X POST localhost:8080/api/kafka/containers/k18-partition0/stop
curl 'localhost:8080/api/logs?channel=kafka.k18'
```

![Kết quả K18: start → assigned lab.orders-0; đọc offset 0..9 của partition 0 (chỉ C1, C3)](/images/results/K18.png "K18 — chỉ partition 0, từ offset 0, rồi pause và stop")

- Sau `start`, `assigned = ["lab.orders-0"]` và listener đọc **offset 0 → 9** — đúng 10 đơn của C1 và C3 (hai khách thuộc partition 0 ở K02).
- `pause` chỉ *yêu cầu* tạm dừng (`pauseRequested: true`); container ngừng gọi `poll` lấy dữ liệu nhưng vẫn giữ kết nối, không rời group.
- `stop` giải phóng hẳn: `running: false`, `assigned: []`. Lần `start` sau đọc lại từ offset 0 vì `initialOffset = "0"`.

## Bài tập

1. Gửi `customers=12&perCustomer=3`. Ba partition có cân bằng hơn không? Ghi lại `partitionByCustomer`.
2. Dùng Kafka UI tạo topic `lab.orders` có thêm partition (Edit → partitions = 6) rồi chạy lại K02. Khách hàng nào đổi partition? Điều gì có thể xảy ra với thứ tự nếu hệ thống đang chạy?
3. Pause container `k02-orders` (`POST /api/kafka/containers/k02-orders/pause`), gửi đơn, rồi xem `GET /api/kafka/k16/groups/lab-orders/lag` (bài Admin sẽ giải thích lag).

```quiz
[
  {"q": "Kafka đảm bảo thứ tự ở phạm vi nào?", "options": ["Toàn topic", "Trong một partition", "Trong một consumer group", "Trong một broker"], "answer": 1, "explain": "Chỉ trong một partition; muốn giữ thứ tự cho một thực thể, dùng cùng key."},
  {"q": "Trong K02, vì sao partition 1 không nhận đơn nào?", "options": ["Partition 1 bị lỗi", "Hash của 4 key C1..C4 chỉ rơi vào partition 0 và 2", "Consumer thứ 2 bị tắt", "Kafka dành partition 1 cho DLT"], "answer": 1, "explain": "Với ít key, phân bố hash có thể lệch: đây là data skew."},
  {"q": "concurrency=3 trên topic 3 partition nghĩa là?", "options": ["3 luồng cùng đọc một partition", "3 consumer trong group, mỗi consumer giữ một partition", "3 group khác nhau", "Gửi mỗi message 3 lần"], "answer": 1, "explain": "Mỗi partition chỉ được một consumer trong group đọc; concurrency > số partition sẽ có consumer rảnh."},
  {"q": "Manual assignment (@TopicPartition) khác consumer group ở điểm nào?", "options": ["Không lưu được offset", "Không có rebalance; ứng dụng tự chỉ định partition (và offset bắt đầu)", "Đọc nhanh hơn gấp đôi", "Chỉ dùng được với transaction"], "answer": 1, "explain": "Consumer tự assign partition, Kafka không chia lại khi có consumer khác tham gia."}
]
```
