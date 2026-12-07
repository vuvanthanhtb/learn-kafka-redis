---
objectives:
  - So sánh ba thuật toán rate limit: fixed window, sliding window log, token bucket
  - Cài đặt cả ba trên Redis: INCR + EXPIRE, Sorted Set + Lua, Hash + Lua (case R12)
  - Đọc timeline OK/429 và hiểu vì sao token bucket cho phép "nạp lại" theo thời gian
---

## Ba thuật toán

![Fixed window đếm theo ô thời gian; sliding window giữ log thời điểm trong ZSET; token bucket nạp token đều đặn](/images/diagrams/redis-rate-limit.svg "Ba cách giới hạn tốc độ")

| Thuật toán | Cấu trúc Redis | Ưu | Nhược |
|---|---|---|---|
| **Fixed window** | String `INCR` + `EXPIRE`, key theo ô thời gian | Đơn giản, rẻ nhất | Biên cửa sổ: có thể lọt **2× limit** trong khoảng ngắn quanh ranh giới |
| **Sliding window log** | Sorted Set: score = thời điểm request | Chính xác tuyệt đối | Bộ nhớ tỉ lệ số request trong cửa sổ |
| **Token bucket** | Hash `{tokens, ts}` | Cho phép burst ngắn, tốc độ trung bình ổn định | Phức tạp hơn một chút |

### Fixed window

```java
long window = now / 1000 / windowSeconds;                     // số thứ tự ô thời gian
String key = "lab:rl:fixed:" + user + ":" + window;
Long count = redis.opsForValue().increment(key);              // INCR
if (count == 1) redis.expire(key, Duration.ofSeconds(windowSeconds));
allowed = count <= limit;
```

### Sliding window log (Lua)

```lua
redis.call('ZREMRANGEBYSCORE', KEYS[1], 0, now - window)     -- bỏ request ngoài cửa sổ
local count = redis.call('ZCARD', KEYS[1])
if count < limit then
  redis.call('ZADD', KEYS[1], now, ARGV[4])                  -- ghi nhận request (member duy nhất)
  redis.call('PEXPIRE', KEYS[1], window)
  return {1, limit - count - 1}
end
return {0, 0}
```

### Token bucket (Lua)

```lua
local data = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(data[1]) or capacity
local ts = tonumber(data[2]) or now
tokens = math.min(capacity, tokens + (now - ts) / 1000 * rate)   -- nạp lại theo thời gian trôi qua
local allowed = 0
if tokens >= 1 then tokens = tokens - 1; allowed = 1 end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now)
```

Cả hai script chạy **nguyên tử** trên Redis: không có hai request nào cùng đọc một trạng thái cũ — điều không thể đảm bảo nếu làm bằng nhiều lệnh từ Java.

## Chạy lab

```bash
for a in fixed sliding bucket; do
  curl -s -X POST "localhost:8080/api/redis/r12/rate-limit/$a/burst?requests=12&limit=5&windowSeconds=10"; echo
done
curl -X POST 'localhost:8080/api/redis/r12/rate-limit/bucket/burst?requests=12&limit=5&windowSeconds=10&gapMs=1000'
for i in 1 2 3; do curl -s -w ' HTTP %{http_code}\n' 'localhost:8080/api/redis/r12/rate-limit/sliding/alice?limit=2'; done
```

![Kết quả R12: burst 12 request, limit 5/10s: cả ba thuật toán 5 OK, 7×429; token bucket cách 1s: 10 OK, 2×429; alice limit 2: OK, OK, 429](/images/results/R12.png "R12 — timeline OK/429 của từng thuật toán")

- **Burst dồn dập** (12 request liền nhau, limit 5/10 s): cả ba thuật toán đều cho **5 OK, 7 × 429**. Khác biệt chỉ lộ ra theo thời gian.
- **Token bucket, mỗi request cách 1 s**: bucket nạp lại `5/10 = 0,5` token mỗi giây. 5 token ban đầu + ~4,5 token nạp thêm trong 11 giây → **10 OK**, chỉ request 10 và 12 bị 429. Fixed/sliding window với cùng nhịp sẽ cho ít hơn.
- **Endpoint đơn lẻ** (`alice`, limit 2): OK (`remaining 1`) → OK (`remaining 0`) → **HTTP 429**. Đây là dạng dùng làm filter trước API thật.

Trong RedisInsight, trạng thái token bucket là một Hash nhỏ `{tokens, ts}` có TTL:

![RedisInsight: Hash lab:rl:bucket:burst-… với field tokens ≈ 2.0 và ts](/images/ui/ri-token-bucket.png "Token bucket lưu số token còn lại và thời điểm cập nhật")

## Thiết kế thực tế

- Trả header `X-RateLimit-Limit`, `X-RateLimit-Remaining`, `Retry-After` để client biết đường lùi.
- Key theo **người dùng/API key**, không chỉ theo IP (NAT, proxy).
- Dùng **thời gian của Redis** (`TIME` trong script) nếu đồng hồ các instance lệch nhau.
- Khi Redis lỗi: *fail-open* (cho qua) hay *fail-closed* (chặn) là quyết định nghiệp vụ — nên rõ ràng.

## Bài tập

1. Chứng minh điểm yếu fixed window: gửi 5 request ở giây 9,9 của cửa sổ và 5 request ở giây 10,1. Bao nhiêu request lọt qua trong 0,2 s?
2. Với sliding window, limit 1 000 req/phút cho 100 000 user: ước lượng bộ nhớ tối đa.
3. Viết filter Spring (`OncePerRequestFilter`) dùng token bucket cho mọi `/api/**`.

```quiz
[
  {"q": "Điểm yếu của fixed window là?", "options": ["Tốn nhiều RAM", "Quanh ranh giới cửa sổ có thể lọt tới 2× limit", "Không dùng được với Redis", "Không có TTL"], "answer": 1, "explain": "Hai cửa sổ liền nhau mỗi cửa sổ đủ limit."},
  {"q": "Sliding window log dùng cấu trúc nào?", "options": ["List", "Sorted Set với score là thời điểm", "HyperLogLog", "Bitmap"], "answer": 1, "explain": "ZREMRANGEBYSCORE bỏ phần ngoài cửa sổ, ZCARD đếm."},
  {"q": "Vì sao token bucket với gap 1s cho 10 OK thay vì 5?", "options": ["Do lỗi", "Bucket nạp lại 0,5 token mỗi giây trong thời gian trôi qua", "Do limit đổi", "Do Redis restart"], "answer": 1, "explain": "rate = limit / window = 0,5 token/s."},
  {"q": "Vì sao dùng Lua cho sliding window và token bucket?", "options": ["Lua đẹp hơn", "Để đọc–tính–ghi nguyên tử, không có race giữa các request", "Redis bắt buộc", "Để mã hoá"], "answer": 1, "explain": "Script chạy trọn vẹn không bị lệnh khác chen ngang."}
]
```
