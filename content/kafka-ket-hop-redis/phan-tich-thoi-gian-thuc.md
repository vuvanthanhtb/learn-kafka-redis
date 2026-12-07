---
objectives:
  - Dựng pipeline phân tích thời gian thực: Kafka nhận sự kiện, Redis giữ số liệu tổng hợp (case C03)
  - Kết hợp batch listener với Redis pipeline để ghi hàng trăm sự kiện trong một round-trip
  - Dùng Sorted Set cho bảng trang xem nhiều nhất và HyperLogLog cho số khách duy nhất
---

## Kiến trúc

![Trình duyệt gửi page view → Kafka lab.pageviews (3 partition, key = page) → batch listener → Redis pipeline: ZINCRBY trending + PFADD uv:page → API trending](/images/diagrams/combo-analytics.svg "Phân tích thời gian thực bằng Kafka + Redis")

- **Kafka** làm bộ đệm bền vững: hấp thụ lưu lượng tăng đột biến, có thể replay khi cần tính lại.
- **Redis** giữ **kết quả tổng hợp** dạng đọc được ngay: dashboard truy vấn trong < 1 ms.
- Lượt xem mỗi trang: **Sorted Set** `lab:analytics:pageviews` (`ZINCRBY`). Khách duy nhất mỗi trang: **HyperLogLog** `lab:analytics:uv:{page}` (`PFADD`), ~12 KB mỗi trang dù có hàng triệu khách.

## Mã trong lab

```java
// Producer: 1 000 page view, trang chọn theo trọng số {/home 40, /products 25, /cart 15, /checkout 8, /blog 8, /about 4}
kafka.send(PAGEVIEWS, view.page(), view);

// Consumer: nhận cả lô, ghi Redis bằng MỘT pipeline
@KafkaListener(id = "c03-analytics", topics = PAGEVIEWS, groupId = "lab-analytics", batch = "true")
public void onBatch(List<PageView> views) {
    redis.executePipelined((RedisCallback<Object>) c -> {
        for (PageView v : views) {
            c.zSetCommands().zIncrBy(TRENDING_BYTES, 1, v.page().getBytes(UTF_8));
            c.hyperLogLogCommands().pfAdd(("lab:analytics:uv:" + v.page()).getBytes(UTF_8), v.visitorId().getBytes(UTF_8));
        }
        return null;
    });
}

// API: top trang + số khách duy nhất
redis.opsForZSet().reverseRangeWithScores(TRENDING, 0, top - 1);   // ZREVRANGE ... WITHSCORES
redis.opsForHyperLogLog().size("lab:analytics:uv:" + page);        // PFCOUNT
```

## Chạy lab

```bash
curl -X POST 'localhost:8080/api/combo/c03/pageviews?count=1000&visitors=200'
sleep 2
curl 'localhost:8080/api/combo/c03/trending?top=6'
curl 'localhost:8080/api/logs?channel=combo.c03'
```

![Kết quả C03: 1000 page view; lô 321, 500, 179 ghi bằng pipeline; trending /home 412 views 175 khách, /products 211/131, /cart 165/107, /blog 96/79, /checkout 85/72, /about 31/29](/images/results/C03.png "C03 — bảng trang xem nhiều nhất và khách duy nhất")

| Trang | Lượt xem | Khách duy nhất |
|---|---|---|
| /home | 412 | 175 |
| /products | 211 | 131 |
| /cart | 165 | 107 |
| /blog | 96 | 79 |
| /checkout | 85 | 72 |
| /about | 31 | 29 |

- Tổng lượt xem = **1 000**, đúng bằng số sự kiện gửi — không mất, không trùng.
- Phân bố bám theo trọng số (40% → 412, 25% → 211…).
- Số khách duy nhất không vượt 200 (tổng số visitor) — `/home` có 175/200 khách ghé.
- 1 000 sự kiện tới listener thành **3 lô: 321, 500, 179** (giới hạn mặc định `max.poll.records = 500`). Mỗi lô chỉ tốn **một round-trip** tới Redis cho ~1 000 lệnh (2 lệnh × số sự kiện) — xem lại hiệu quả pipeline ở bài R16.

![RedisInsight: Sorted Set lab:analytics:pageviews với /home 412, /products 211, /cart 165, /blog 96, /checkout 85, /about 31](/images/ui/ri-analytics.png "lab:analytics:pageviews trong RedisInsight")

![Kafka UI: topic lab.pageviews, key là đường dẫn trang; /home, /checkout ở partition 0, /cart, /products, /blog ở partition 2](/images/ui/ku-pageviews.png "lab.pageviews — key là đường dẫn trang")

## Đúng-một-lần cho số liệu tổng hợp?

`ZINCRBY` **không idempotent**: nếu consumer crash sau khi ghi Redis nhưng trước khi commit offset, lô đó được xử lý lại → đếm dư. Với analytics, sai số nhỏ thường chấp nhận được. Khi cần chính xác:

- Lưu **offset đã xử lý** của từng partition vào Redis **trong cùng `MULTI/EXEC`** với các lệnh tăng; khi khởi động, `seek` tới offset đó (bỏ qua commit của Kafka).
- Hoặc dùng **Kafka Streams** đếm (exactly-once trong Kafka, bài K15) rồi đồng bộ kết quả sang Redis bằng lệnh `SET` (idempotent).

Còn `PFADD` thì **tự nhiên idempotent** — thêm cùng visitor nhiều lần không đổi kết quả.

## Mở rộng

- **Theo thời gian**: key theo giờ/ngày (`lab:analytics:pageviews:2026-12-07`) + `EXPIRE`; tổng hợp tuần bằng `ZUNIONSTORE` và `PFMERGE`.
- **Nhiều instance**: tăng partition của `lab.pageviews`, mỗi instance một phần; các lệnh `ZINCRBY`/`PFADD` cộng dồn an toàn trên Redis.

## Bài tập

1. Gửi thêm 5 000 page view với `visitors=10000`. Số khách duy nhất của `/home` thay đổi thế nào? Sai số HLL khoảng bao nhiêu?
2. Thêm key theo phút `lab:analytics:pv:{yyyyMMddHHmm}` và viết API trả biểu đồ 10 phút gần nhất.
3. Cài cơ chế lưu offset vào Redis trong cùng `MULTI/EXEC` để đếm chính xác tuyệt đối.

```quiz
[
  {"q": "Vì sao C03 dùng batch listener kết hợp Redis pipeline?", "options": ["Để giữ thứ tự", "Để ghi cả lô sự kiện vào Redis với một round-trip mạng", "Để dùng transaction Kafka", "Để giảm số partition"], "answer": 1, "explain": "Hàng trăm lệnh trong một lần gửi."},
  {"q": "Cấu trúc nào đếm số khách duy nhất của mỗi trang với bộ nhớ cố định?", "options": ["List", "HyperLogLog", "Hash", "Stream"], "answer": 1, "explain": "PFADD / PFCOUNT, ~12 KB mỗi key."},
  {"q": "Vì sao 1 000 sự kiện thành các lô 321, 500, 179?", "options": ["Ngẫu nhiên hoàn toàn", "Mỗi lần poll trả tối đa max.poll.records = 500 bản ghi", "Do 3 partition có kích thước đó", "Do Redis giới hạn"], "answer": 1, "explain": "Kích thước lô phụ thuộc dữ liệu sẵn có và giới hạn 500."},
  {"q": "Lệnh nào KHÔNG idempotent nếu lô bị xử lý lại?", "options": ["PFADD", "ZINCRBY", "SET", "SADD"], "answer": 1, "explain": "ZINCRBY cộng dồn; xử lý lại sẽ đếm dư."}
]
```
