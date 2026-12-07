---
objectives:
  - Lưu entity vào Redis bằng Spring Data Redis Repository (@RedisHash, @Indexed, @TimeToLive) (case R19)
  - Hiểu cấu trúc key mà repository tạo ra: Hash cho entity, Set cho chỉ mục
  - Nhận sự kiện khi key hết hạn bằng keyspace notification (case R18) và biết giới hạn của nó
---

## Spring Data Redis Repository

Khi dữ liệu có hình dạng "entity" (phiên đăng nhập, giỏ hàng, mã OTP), có thể dùng repository giống JPA thay vì tự viết lệnh Redis:

```java
@RedisHash("lab:sessions")
public record UserSession(@Id String id,
                          @Indexed String userId,       // tạo chỉ mục để findByUserId
                          String device,
                          Instant createdAt,
                          @TimeToLive Long ttlSeconds) {}  // TTL riêng cho từng entity

public interface UserSessionRepository extends CrudRepository<UserSession, String> {
    List<UserSession> findByUserId(String userId);
}
```

Repository ánh xạ mỗi entity thành các key:

| Key | Kiểu | Nội dung |
|---|---|---|
| `lab:sessions:{id}` | Hash | Các field của entity + `_class` |
| `lab:sessions` | Set | Tập mọi id (để `findAll`, `count`) |
| `lab:sessions:userId:{userId}` | Set | Chỉ mục: các id có `userId` này |
| `lab:sessions:{id}:idx` | Set | Danh sách chỉ mục chứa entity (để dọn khi xoá) |

### Chạy lab

```bash
curl -X POST 'localhost:8080/api/redis/r19/sessions?userId=u1&device=iphone'
curl -X POST 'localhost:8080/api/redis/r19/sessions?userId=u1&device=macbook'
curl 'localhost:8080/api/redis/r19/sessions?userId=u1'
curl localhost:8080/api/redis/r19/sessions/<id>/raw
```

![Kết quả R19: tạo 2 session cho u1 (iphone, macbook) TTL 600; findByUserId trả 2; raw HGETALL, TTL 600, SMEMBERS chỉ mục userId](/images/results/R19.png "R19 — entity, chỉ mục và dữ liệu thô bên dưới")

- `findByUserId("u1")` trả **2 session**: repository đọc Set `lab:sessions:userId:u1` rồi `HGETALL` từng id.
- Endpoint `raw` cho thấy dữ liệu thật: Hash có `_class`, `createdAt`, `device`, `id`, `ttlSeconds`, `userId`; `TTL = 600`.
- `Instant` được lưu dạng chuỗi ISO-8601.

![RedisInsight: Hash lab:sessions:<id> với các field và TTL](/images/ui/ri-session.png "RedisInsight — session lưu dưới dạng Hash")

> **Cảnh báo về TTL và chỉ mục**: khi Hash hết hạn, Redis chỉ xoá chính Hash đó; Set `lab:sessions` và chỉ mục **vẫn còn id cũ**. Spring Data dọn chúng nhờ lắng nghe sự kiện hết hạn — cần bật `@EnableRedisRepositories(enableKeyspaceEvents = ON_STARTUP)` và giữ một "phantom key" (`...:phantom`). Lab dùng cấu hình mặc định nên bạn có thể thấy id "mồ côi" sau 10 phút. Với dữ liệu lớn, nhiều team tự quản lý key thay vì dùng repository.

## Keyspace notification — "báo tôi khi key hết hạn"

Redis có thể **publish một sự kiện Pub/Sub** mỗi khi key bị thay đổi. Bật bằng cấu hình `notify-keyspace-events` (docker-compose của lab đặt `Ex`):

- `E` — phát sự kiện dạng *keyevent*: kênh `__keyevent@<db>__:<sự kiện>`, nội dung là tên key.
- `x` — sự kiện **expired**.

```java
container.addMessageListener((message, pattern) -> {
    String key = new String(message.getBody(), StandardCharsets.UTF_8);
    if (key.startsWith("lab:"))
        log.add("redis.r18", "key HẾT HẠN: %s (kênh %s)", key, new String(message.getChannel(), UTF_8));
}, new PatternTopic("__keyevent@*__:expired"));
```

```bash
curl -X POST 'localhost:8080/api/redis/r18/expire?key=lab:ks:otp:0900000000&seconds=3'
sleep 5
curl 'localhost:8080/api/logs?channel=redis.r18'
```

![Kết quả R18: key lab:ks:otp:0900000000 hết hạn sau 3s, sự kiện trên kênh __keyevent@0__:expired; kèm các key lab:* khác hết hạn](/images/results/R18.png "R18 — sự kiện hết hạn của OTP và các key khác")

- Sau ~3 giây, listener nhận `key HẾT HẠN: lab:ks:otp:0900000000 (kênh __keyevent@0__:expired)`.
- Log còn ghi nhận các key khác của lab vừa hết hạn: khoá `lab:str:lock` (R01), bộ đếm rate limit `lab:rl:sliding:alice`, `lab:rl:bucket:burst-…` (R12) — listener nghe **mọi** key hết hạn của db 0.

Ứng dụng: thông báo OTP hết hạn, huỷ giữ chỗ quá giờ, đóng phiên, hàng đợi trễ đơn giản.

### Giới hạn quan trọng

1. **Không đúng giờ tuyệt đối**: Redis xoá key hết hạn khi có ai truy cập key (*lazy*) hoặc khi chu kỳ dọn nền quét trúng (*active*, ~10 lần/giây, lấy mẫu ngẫu nhiên). Sự kiện có thể trễ.
2. **Fire-and-forget**: đây là Pub/Sub — ứng dụng offline đúng lúc đó sẽ **mất sự kiện vĩnh viễn**.
3. Nhiều instance cùng subscribe → **mỗi instance đều nhận** → cần chống xử lý trùng.
4. Trong Redis Cluster, mỗi node chỉ phát sự kiện cho key của chính nó.

Việc quan trọng (hoàn tiền khi giữ chỗ hết hạn) nên dùng Sorted Set làm hàng đợi trễ hoặc Kafka; keyspace event chỉ là tín hiệu "tiện lợi".

## Bài tập

1. Tạo session rồi `DELETE` nó qua `repository.deleteById` (viết thêm endpoint). Kiểm tra trong RedisInsight các Set chỉ mục có được dọn không.
2. Đổi `notify-keyspace-events` thành `KEA` bằng `redis-cli -p 6380 CONFIG SET` và subscribe `__keyspace@0__:lab:ks:*` bằng `redis-cli PSUBSCRIBE`. Quan sát các sự kiện `set`, `expire`, `expired`.
3. Thiết kế hàng đợi trễ bằng Sorted Set (score = thời điểm chạy) có thể thay thế keyspace event cho việc "huỷ đơn chưa thanh toán sau 15 phút".

```quiz
[
  {"q": "@Indexed trên field userId tạo ra gì trong Redis?", "options": ["Một Hash mới", "Set lab:sessions:userId:{userId} chứa các id", "Một Sorted Set", "Một index RediSearch"], "answer": 1, "explain": "findByUserId đọc Set chỉ mục này."},
  {"q": "notify-keyspace-events Ex nghĩa là?", "options": ["Bật mọi sự kiện", "Phát sự kiện keyevent cho loại expired", "Tắt sự kiện", "Chỉ log ra file"], "answer": 1, "explain": "E = keyevent channel, x = expired."},
  {"q": "Vì sao không nên dựa vào keyspace event cho việc hoàn tiền?", "options": ["Vì quá chậm", "Vì là Pub/Sub fire-and-forget: app offline sẽ mất sự kiện, và thời điểm không chính xác", "Vì tốn RAM", "Vì Redis không hỗ trợ"], "answer": 1, "explain": "Cần cơ chế bền vững như ZSET delay queue hoặc Kafka."},
  {"q": "Khi Hash entity hết hạn, Set chỉ mục có tự xoá id không?", "options": ["Có, Redis tự làm", "Không, cần Spring Data lắng nghe keyspace event để dọn", "Có nếu dùng @Id", "Chỉ trong Redis Cluster"], "answer": 1, "explain": "Bật enableKeyspaceEvents để repository dọn chỉ mục."}
]
```
