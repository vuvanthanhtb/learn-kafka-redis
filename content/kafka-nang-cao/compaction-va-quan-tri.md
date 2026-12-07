---
objectives:
  - Hiểu log compaction: giữ bản ghi mới nhất cho mỗi key, tombstone để xoá key (case K17)
  - Quan sát log trước và sau khi compaction chạy
  - Dùng AdminClient để tạo topic, liệt kê consumer group và tính consumer lag (case K16)
---

## Hai chính sách dọn dữ liệu

| `cleanup.policy` | Dọn thế nào | Dùng cho |
|---|---|---|
| `delete` (mặc định) | Xoá segment cũ hơn `retention.ms` / vượt `retention.bytes` | Luồng sự kiện |
| `compact` | Với mỗi key, chỉ giữ **bản ghi mới nhất**; value `null` (**tombstone**) xoá key | Trạng thái hiện tại: cấu hình, hồ sơ user, changelog của KTable, `__consumer_offsets` |

![Log trước compaction: user-1 Hà Nội, user-2 Đà Nẵng, user-1 TP.HCM, user-2 null; sau compaction: user-1 TP.HCM, user-2 tombstone, rồi biến mất](/images/diagrams/kafka-compaction.svg "Log compaction và tombstone")

Compaction **không đổi offset** của bản ghi được giữ lại — chỉ để lại "lỗ hổng". Segment đang ghi (*active segment*) không bao giờ bị nén, vì vậy lab cấu hình topic để compaction chạy rất nhanh:

```java
TopicBuilder.name(COMPACTED).partitions(1).compact()
        .config(TopicConfig.SEGMENT_MS_CONFIG, "10000")                 // đóng segment sau 10s
        .config(TopicConfig.MIN_CLEANABLE_DIRTY_RATIO_CONFIG, "0.01")   // nén ngay khi có chút dữ liệu "bẩn"
        .config(TopicConfig.DELETE_RETENTION_MS_CONFIG, "10000")        // giữ tombstone 10s rồi xoá
        .build()
```

![Kafka UI: Settings của lab.compacted với cleanup.policy=compact, segment.ms=10000](/images/ui/ku-compacted-settings.png "Cấu hình topic lab.compacted")

## Case K17 — hồ sơ địa chỉ người dùng

```java
public Map<String, Object> put(String key, String value) { return meta(kafka.send(COMPACTED, key, value).get()); }
public Map<String, Object> delete(String key)            { return meta(kafka.send(COMPACTED, key, null).get()); } // tombstone

@KafkaListener(id = "k17-compacted", topics = COMPACTED, groupId = "lab-compacted-#{T(java.util.UUID).randomUUID()}")
public void onRecord(ConsumerRecord<String, Object> rec) {
    if (rec.value() == null) view.remove(rec.key());   // dựng lại "bảng" trong bộ nhớ từ log
    else view.put(rec.key(), rec.value());
}
```

Group id ngẫu nhiên mỗi lần khởi động + `auto-offset-reset: earliest` → app luôn **đọc lại toàn bộ topic** để dựng `view`. Đây là cách dùng topic compacted làm nguồn dữ liệu bền vững.

```bash
curl -X PUT 'localhost:8080/api/kafka/k17/compacted/user-1?value=Hà Nội'
curl -X PUT 'localhost:8080/api/kafka/k17/compacted/user-2?value=Đà Nẵng'
curl -X PUT 'localhost:8080/api/kafka/k17/compacted/user-1?value=TP.HCM'
curl -X DELETE localhost:8080/api/kafka/k17/compacted/user-2
curl localhost:8080/api/kafka/k17/compacted          # view hiện tại
curl localhost:8080/api/kafka/k17/compacted/raw      # log thô trên broker
sleep 15                                             # chờ segment đóng
curl -X PUT 'localhost:8080/api/kafka/k17/compacted/user-3?value=Huế'   # ghi thêm để cuộn segment
sleep 5
curl localhost:8080/api/kafka/k17/compacted/raw
```

![Kết quả K17: view {user-1: TP.HCM}; raw trước compaction offset 0..3; sau compaction còn offset 2 TP.HCM, 3 tombstone, 4 Huế](/images/results/K17.png "K17 — log thô trước và sau compaction")

| Thời điểm | Log thô trên broker |
|---|---|
| Trước | `0 user-1=Hà Nội`, `1 user-2=Đà Nẵng`, `2 user-1=TP.HCM`, `3 user-2=null` |
| Sau | `2 user-1=TP.HCM`, `3 user-2=null`, `4 user-3=Huế` |

- Offset 0 và 1 biến mất vì đã có bản mới hơn cho cùng key; offset 2, 3 **giữ nguyên số offset**.
- Tombstone (offset 3) **vẫn còn** một thời gian (`delete.retention.ms`) để các consumer đang đọc kịp thấy lệnh xoá; sau đó nó cũng bị dọn.
- `view` của app chỉ còn `{user-1: TP.HCM}` (cộng `user-3` sau lần ghi cuối).

![Kafka UI: lab.compacted còn offset 2 user-1 TP.HCM, 3 user-2 (tombstone, value rỗng), 4 user-3 Huế](/images/ui/ku-compacted-messages.png "lab.compacted — chỉ còn bản ghi mới nhất mỗi key")

## Case K16 — quản trị bằng AdminClient

```java
try (Admin admin = Admin.create(kafkaAdmin.getConfigurationProperties())) {
    admin.listTopics().names().get();                                   // liệt kê topic
    admin.listGroups(ListGroupsOptions.forConsumerGroups()).all().get(); // liệt kê group + trạng thái
    var committed = admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().get();
    var latest = admin.listOffsets(... OffsetSpec.latest() ...).all().get();
    // lag = latest - committed cho từng partition
}
```

```bash
curl -X POST 'localhost:8080/api/kafka/k16/topics?name=lab.demo-admin&partitions=6'
curl localhost:8080/api/kafka/k16/topics
curl localhost:8080/api/kafka/k16/groups
```

**Consumer lag** = số bản ghi đã có trên partition mà group chưa xử lý. Đây là chỉ số sức khoẻ quan trọng nhất của consumer: lag tăng liên tục nghĩa là consumer chậm hơn producer. Lab tạo lag có chủ đích bằng cách pause consumer `k02-orders`:

```bash
curl -X POST localhost:8080/api/kafka/containers/k02-orders/pause
curl -X POST 'localhost:8080/api/kafka/k02/orders?customers=4&perCustomer=5'
curl localhost:8080/api/kafka/k16/groups/lab-orders/lag        # totalLag 20
curl -X POST localhost:8080/api/kafka/containers/k02-orders/resume
sleep 3
curl localhost:8080/api/kafka/k16/groups/lab-orders/lag        # totalLag 0
```

![Kết quả K16: tạo lab.demo-admin 6 partition; danh sách topic và group Stable; lag lab-orders 20 khi pause (committed 20, end 30 mỗi partition), 0 sau resume](/images/results/K16.png "K16 — topic, group và consumer lag")

- Khi pause: partition `lab.orders-0` và `lab.orders-2` đều `committed = 20`, `end = 30` → lag 10 mỗi partition, **totalLag = 20**.
- Sau resume: `committed = 30 = end` → **totalLag = 0**.

Kafka UI cũng hiển thị *current offset*, *end offset* và lag theo partition ở trang group (ảnh chụp lúc consumer đang pause):

![Kafka UI: group lab-orders, partition 0 và 2 có current offset 20, end offset 30](/images/ui/ku-group-orders-lag.png "lab-orders khi consumer bị pause")

> Cột *Consumer Lag* của Kafka UI được tính theo chu kỳ và có thể chậm hơn thực tế; hãy đối chiếu *end offset − current offset* như ảnh trên, hoặc dùng API/metrics `records-lag-max` của consumer.

## Bài tập

1. Gửi 100 lần cập nhật cho `user-1` rồi chờ compaction. Còn bao nhiêu bản ghi của `user-1`?
2. Vì sao topic compacted **bắt buộc** mọi bản ghi phải có key?
3. Viết script cảnh báo khi `totalLag` của một group > 1000 trong 3 lần kiểm tra liên tiếp.

```quiz
[
  {"q": "Log compaction giữ lại gì?", "options": ["Bản ghi cũ nhất mỗi key", "Bản ghi mới nhất mỗi key", "Mọi bản ghi trong 7 ngày", "Chỉ tombstone"], "answer": 1, "explain": "cleanup.policy=compact giữ giá trị mới nhất."},
  {"q": "Tombstone là gì?", "options": ["Bản ghi lỗi", "Bản ghi có value null, đánh dấu xoá key", "Control record của transaction", "Bản ghi trong DLT"], "answer": 1, "explain": "Sau delete.retention.ms tombstone cũng bị dọn."},
  {"q": "Sau compaction, offset của bản ghi user-1=TP.HCM là?", "options": ["Đổi thành 0", "Giữ nguyên 2", "Đổi thành 1", "Không xác định"], "answer": 1, "explain": "Compaction không đánh lại offset."},
  {"q": "Consumer lag = ?", "options": ["Số consumer trong group", "End offset − committed offset", "Thời gian xử lý một bản ghi", "Số partition"], "answer": 1, "explain": "Số bản ghi group chưa xử lý."}
]
```
