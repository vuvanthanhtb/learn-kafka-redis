---
objectives:
  - Hiểu Redis là gì, vì sao nhanh (RAM, đơn luồng thực thi lệnh, cấu trúc dữ liệu tối ưu)
  - Thành thạo String: SET/GET, TTL, NX/XX, INCR, MSET/MGET, GETEX/GETDEL và lưu object dạng JSON (case R01)
  - Đặt tên key theo quy ước và duyệt/xoá key an toàn bằng SCAN + UNLINK thay vì KEYS + DEL (case R20)
---

## Redis trong một trang

Redis là kho **key → value** nằm trong RAM. Value không chỉ là chuỗi mà là **cấu trúc dữ liệu**: String, Hash, List, Set, Sorted Set, Stream, cùng HyperLogLog, Bitmap, Geo.

![Chín kiểu dữ liệu Redis dùng trong lab và ứng dụng tiêu biểu](/images/diagrams/redis-datatypes.svg "Các kiểu dữ liệu Redis trong lab")

Vì sao nhanh?

- Dữ liệu trong RAM, mỗi lệnh thường là O(1) hoặc O(log N).
- **Thực thi lệnh trên một luồng** → không cần khoá; mọi lệnh đơn lẻ đều **nguyên tử**. (Redis 6+ dùng thêm luồng cho I/O mạng, nhưng việc chạy lệnh vẫn tuần tự.)
- Độ bền tuỳ chọn: snapshot RDB và/hoặc nhật ký AOF (lab bật `--appendonly yes`).

Quy ước key trong lab: `lab:<nhóm>:<thực thể>:<id>`, vd. `lab:str:counter`, `lab:hash:user:1`. Dấu `:` giúp RedisInsight hiển thị thành cây và giúp `SCAN MATCH lab:str:*`.

## Case R01 — String

```java
ops.set("lab:str:greeting", "xin chào", Duration.ofSeconds(60));          // SET ... EX 60
ops.setIfAbsent("lab:str:lock", "A", Duration.ofSeconds(30));            // SET ... NX EX 30
ops.setIfPresent("lab:str:missing", "X");                                 // SET ... XX
ops.increment("lab:str:counter");                                         // INCR
ops.getAndExpire("lab:str:a", Duration.ofSeconds(10));                    // GETEX ... EX 10
ops.getAndDelete("lab:str:b");                                            // GETDEL
json.opsForValue().set("lab:str:product:99", product, Duration.ofMinutes(5)); // JSON có @class
```

```bash
curl -X POST localhost:8080/api/redis/r01/strings
```

![Kết quả R01: trace từng lệnh SET/GET/TTL/NX/XX/INCR/MGET/GETEX/GETDEL và object JSON](/images/results/R01.png "R01 — mỗi dòng là một lệnh Redis tương đương và kết quả")

Đọc trace:

- `APPEND ' Redis'` trả về **15** — độ dài tính theo **byte** UTF-8: "xin chào" có chữ "à" chiếm 2 byte.
- `SET lab:str:lock A NX` → `true`; lần hai với `B` → `false`. Đây là nền tảng của **khoá phân tán** và **chống xử lý trùng** (bài R11, C01).
- `SET ... XX` trên key chưa tồn tại → `false` (chỉ ghi khi đã có).
- `INCR/INCRBY/DECR/INCRBYFLOAT` → 1, 11, 10, 10.5: bộ đếm nguyên tử, không cần đọc–sửa–ghi.
- `MGET` trả `null` cho key không tồn tại; `GETDEL` đọc rồi xoá nên `EXISTS` sau đó là `false`.
- Object `Product` được lưu dạng JSON **kèm `@class`** (do `GenericJacksonJsonRedisSerializer` bật default typing) nên đọc lại được đúng kiểu Java. Lab chỉ cho phép các package tin cậy (`allowIfSubType("com.lab.kafkaredis.")`) để tránh lỗ hổng deserialization.

Trên RedisInsight, key `lab:str:product:99` hiển thị JSON và TTL còn lại:

![RedisInsight: String lab:str:product:99 chứa JSON có @class, TTL](/images/ui/ri-string-json.png "RedisInsight — String chứa JSON")

## Case R20 — SCAN thay vì KEYS, UNLINK thay vì DEL

`KEYS lab:*` duyệt **toàn bộ** keyspace trong một lệnh O(N) — với hàng triệu key, Redis bị chặn hàng giây và mọi client khác phải chờ. `SCAN` trả về theo **lô** kèm con trỏ, mỗi lần chỉ tốn một chút.

```java
try (Cursor<String> cursor = redis.scan(ScanOptions.scanOptions().match(pattern).count(200).build())) {
    while (cursor.hasNext() && out.size() < limit) { ... redis.type(key) ... redis.getExpire(key) ... }
}
// xoá: gom 500 key/lô rồi UNLINK (giải phóng bộ nhớ ở luồng nền)
Long n = redis.unlink(keys);
```

```bash
curl 'localhost:8080/api/redis/r20/keys?pattern=lab:str:*'
curl 'localhost:8080/api/redis/r20/keys?pattern=lab:hll:*'
curl -X DELETE 'localhost:8080/api/redis/r20/keys?pattern=lab:bitmap:*'
```

![Kết quả R20: liệt kê key lab:str:* và lab:hll:* kèm type, ttl; xoá 5 key lab:bitmap:*](/images/results/R20.png "R20 — SCAN kèm TYPE/TTL và UNLINK theo lô")

- `ttl = -1` nghĩa là key **không có hạn**; `ttl = 29` là còn 29 giây; (`-2` sẽ là key không tồn tại).
- `lab:hll:*` có type `string` — HyperLogLog thực chất được lưu như một String đặc biệt.
- Lab chặn pattern không bắt đầu bằng `lab:` — một hàng rào an toàn nên có trong mọi công cụ xoá hàng loạt.

## Bài tập

1. Dùng `redis-cli -p 6380` gõ lại 5 lệnh đầu của R01 và so kết quả với trace. Thử `OBJECT ENCODING lab:str:counter` trước và sau `INCRBYFLOAT`.
2. Tạo 100 000 key bằng `redis-cli -p 6380 DEBUG POPULATE 100000 lab:pop` rồi so thời gian `KEYS lab:pop:*` với `SCAN 0 MATCH lab:pop:* COUNT 1000`. Dọn bằng API R20.
3. Vì sao `SET key value NX EX 30` phải là **một lệnh**, thay vì `SETNX` rồi `EXPIRE`?

```quiz
[
  {"q": "Vì sao mỗi lệnh Redis đơn lẻ là nguyên tử?", "options": ["Vì Redis dùng transaction cho mọi lệnh", "Vì lệnh được thực thi tuần tự trên một luồng", "Vì Redis ghi đĩa trước khi trả lời", "Vì có khoá toàn cục ở client"], "answer": 1, "explain": "Event loop đơn luồng thực thi lần lượt từng lệnh."},
  {"q": "SET k v NX trả về false nghĩa là?", "options": ["Redis lỗi", "Key đã tồn tại nên không ghi", "Key không tồn tại", "TTL đã hết"], "answer": 1, "explain": "NX = chỉ ghi khi chưa có."},
  {"q": "Vì sao không nên dùng KEYS trên production?", "options": ["Vì KEYS trả về sai", "Vì KEYS là O(N) và chặn Redis trong lúc duyệt", "Vì KEYS xoá key", "Vì KEYS cần quyền admin"], "answer": 1, "explain": "Dùng SCAN theo lô thay thế."},
  {"q": "TTL trả về -1 nghĩa là?", "options": ["Key không tồn tại", "Key tồn tại nhưng không có thời hạn", "Key vừa hết hạn", "Lỗi"], "answer": 1, "explain": "-2 mới là key không tồn tại."}
]
```
