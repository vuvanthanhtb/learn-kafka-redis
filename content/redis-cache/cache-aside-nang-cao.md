---
objectives:
  - Nhận diện ba sự cố kinh điển của cache: penetration, avalanche, breakdown (stampede)
  - Viết tay cache-aside với negative caching, TTL có jitter và mutex SET NX giữa nhiều instance (case R10)
  - Biết khi nào nên tự viết thay vì dùng @Cacheable
---

## Ba sự cố của cache

| Sự cố | Mô tả | Cách chống trong R10 |
|---|---|---|
| **Penetration** (xuyên thủng) | Truy vấn id **không tồn tại** liên tục → luôn miss → luôn đập vào DB (thường do bot/tấn công) | **Negative caching**: cache cả kết quả "không có" (marker `__NULL__`) với TTL ngắn |
| **Avalanche** (tuyết lở) | Rất nhiều key **hết hạn cùng lúc** (cùng nạp lúc khởi động, cùng TTL) → DB bị dồn tải | **TTL + jitter** ngẫu nhiên: 300 s + 0…59 s |
| **Breakdown / stampede** | Một key **rất nóng** hết hạn → hàng trăm request cùng miss, cùng nạp DB | **Mutex** `SET key:loading NX EX 5`: chỉ một request nạp, số còn lại chờ rồi đọc cache |

`@Cacheable(sync = true)` chỉ khoá **trong một JVM**; khi có 10 instance thì vẫn tới 10 request vào DB. Mutex Redis hoạt động **giữa mọi instance**.

## Mã trong lab

```java
public Map<String, Object> get(long id) throws InterruptedException {
    String key = "lab:aside:product:" + id;
    for (int attempt = 0; attempt < 50; attempt++) {
        Object cached = redis.opsForValue().get(key);
        if (NULL_MARKER.equals(cached)) { /* NEGATIVE HIT */ break; }
        if (cached instanceof Product p) { /* HIT */ break; }

        String lock = key + ":loading";                                     // miss → giành mutex
        if (Boolean.TRUE.equals(redis.opsForValue().setIfAbsent(lock, "1", Duration.ofSeconds(5)))) {
            try {
                Product p = repository.findById(id);
                if (p == null) redis.opsForValue().set(key, NULL_MARKER, Duration.ofSeconds(30));
                else {
                    long jitter = ThreadLocalRandom.current().nextLong(0, 60);
                    redis.opsForValue().set(key, p, Duration.ofSeconds(300 + jitter));
                }
            } finally { redis.delete(lock); }
            break;
        }
        Thread.sleep(50);                                                   // request khác đang nạp → chờ
    }
    ...
}
```

## Chạy lab

```bash
curl -X DELETE 'localhost:8080/api/redis/r20/keys?pattern=lab:aside:*'
curl localhost:8080/api/redis/r10/cache-aside/2       # MISS
curl localhost:8080/api/redis/r10/cache-aside/2       # HIT
curl localhost:8080/api/redis/r10/cache-aside/404     # MISS, id không tồn tại
curl localhost:8080/api/redis/r10/cache-aside/404     # NEGATIVE HIT
```

![Kết quả R10: id 2 MISS 502ms ttl 353 → HIT 0ms; id 404 MISS 501ms ttl 30 → NEGATIVE HIT 2ms](/images/results/R10.png "R10 — HIT, MISS và negative caching")

- Id 2: `MISS → nạp từ DB` 502 ms, `ttlSeconds = 353` = 300 + jitter **53** giây. Chạy lại bạn sẽ thấy một con số khác trong khoảng 300–359.
- Id 2 lần hai: `HIT`, 0 ms.
- Id 404: lần đầu vẫn phải hỏi DB (501 ms) và nhận `null` → cache marker với **TTL 30 s**.
- Id 404 lần hai: `NEGATIVE HIT` 2 ms — DB không bị hỏi nữa. Kẻ tấn công gửi hàng nghìn request id 404 cũng chỉ chạm DB **một lần mỗi 30 giây**.

## Thử stampede

```bash
curl -s -X DELETE 'localhost:8080/api/redis/r20/keys?pattern=lab:aside:*' >/dev/null
seq 1 20 | xargs -P 20 -I{} curl -s localhost:8080/api/redis/r10/cache-aside/5 | grep -o '"source":"[^"]*"' | sort | uniq -c
```

Kết quả khi thử trên lab:

```text
     19 "source":"HIT sau khi chờ request khác nạp"
      1 "source":"MISS → nạp từ DB"
```

20 request cùng lúc nhưng DB **chỉ bị hỏi một lần**; 19 request còn lại chờ (mỗi lần 50 ms) rồi đọc từ cache.

## Những lựa chọn nâng cao

- **Refresh-ahead**: khi TTL còn < 10%, một luồng nền nạp lại trước khi hết hạn → key nóng không bao giờ miss.
- **Hai tầng cache**: Caffeine (trong JVM, vài micro giây) phía trước Redis; dùng Pub/Sub hoặc Kafka để huỷ tầng local.
- **Bloom filter** (RedisBloom) trước DB: chặn penetration với id ngẫu nhiên không lặp lại.

## Bài tập

1. Giảm TTL mutex xuống 100 ms trong khi DB mất 500 ms. Chạy thử stampede: chuyện gì xảy ra và vì sao?
2. Vì sao negative cache nên có TTL ngắn hơn nhiều so với cache thường?
3. Thêm "refresh-ahead": nếu `TTL < 30s` khi HIT thì nạp lại bất đồng bộ.

```quiz
[
  {"q": "Negative caching chống lại sự cố nào?", "options": ["Avalanche", "Penetration — truy vấn liên tục id không tồn tại", "Stampede", "Mất kết nối Redis"], "answer": 1, "explain": "Cache cả kết quả rỗng để DB không bị hỏi lặp lại."},
  {"q": "Vì sao thêm jitter vào TTL?", "options": ["Để tiết kiệm RAM", "Để các key không hết hạn cùng lúc gây dồn tải DB (avalanche)", "Để Redis nhanh hơn", "Để mã hoá dữ liệu"], "answer": 1, "explain": "300 + random(0..59) giây."},
  {"q": "Mutex SET NX trong R10 khác @Cacheable(sync=true) ở điểm nào?", "options": ["Không khác", "Hoạt động giữa nhiều instance ứng dụng", "Nhanh hơn 10 lần", "Không cần TTL"], "answer": 1, "explain": "sync=true chỉ khoá trong một JVM."},
  {"q": "Vì sao mutex cần TTL (EX 5)?", "options": ["Để Redis tự xoá nếu instance giữ khoá bị chết", "Để tăng tốc", "Bắt buộc theo cú pháp", "Để đếm số request"], "answer": 0, "explain": "Không có TTL, instance chết sẽ để lại khoá vĩnh viễn → mọi request chờ mãi."}
]
```
