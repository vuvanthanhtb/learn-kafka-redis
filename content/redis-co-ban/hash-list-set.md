---
objectives:
  - Dùng Hash để lưu object nhiều field, cập nhật từng field và đặt TTL cho từng field (Redis 7.4, case R02)
  - Dùng List làm queue, stack, danh sách "mới nhất" có giới hạn và hàng đợi tin cậy với LMOVE (case R03)
  - Dùng Set cho tập phần tử duy nhất và phép giao/hợp/hiệu (case R04)
---

## Hash — object nhiều field

Hash là một "bản ghi" `field → value` dưới một key. So với lưu cả object JSON trong String, Hash cho phép **đọc/sửa từng field** mà không phải đọc–ghi toàn bộ, và `HINCRBY` một field là nguyên tử.

```bash
curl -X POST localhost:8080/api/redis/r02/hash
```

![Kết quả R02: HSET/HGET/HMGET/HINCRBY/HSETNX/HDEL/HGETALL và HEXPIRE/HTTL cho field otp](/images/results/R02.png "R02 — Hash và TTL từng field")

- `HMGET ... name email phone` → `["An", "an@example.com", null]`: field không tồn tại trả `null`.
- `HSETNX name Bình` → `false` vì field `name` đã có.
- **Redis 7.4** thêm TTL **theo field**: `HEXPIRE lab:hash:user:1 30 FIELDS 1 otp` → field `otp` tự biến mất sau 30 giây, các field khác vẫn còn. Trước 7.4, muốn OTP hết hạn phải tách sang key riêng.

RedisInsight hiển thị cột *TTL* cho từng field (field `otp` có TTL, `name`/`points` là *No Limit*):

![RedisInsight: Hash lab:hash:user:1 với cột TTL theo field](/images/ui/ri-hash.png "RedisInsight — Hash, TTL từng field")

## List — queue, stack, "mới nhất", hàng đợi tin cậy

List là danh sách liên kết hai đầu: thêm/lấy ở hai đầu là O(1).

| Mẫu | Lệnh |
|---|---|
| Queue (FIFO) | `RPUSH` vào cuối, `LPOP` ở đầu |
| Stack (LIFO) | `LPUSH` + `LPOP` |
| N mục mới nhất | `LPUSH` + `LTRIM 0 N-1` |
| Hàng đợi tin cậy | `LMOVE src processing` → xử lý xong `LREM processing` |
| Chờ việc | `BLPOP key timeout` (chặn tới khi có phần tử) |

```bash
curl -X POST localhost:8080/api/redis/r03/list
```

![Kết quả R03: queue trả j1, stack trả c, recent giữ 5 mục mới nhất, LMOVE j2 sang processing, BLPOP chờ ~1018ms](/images/results/R03.png "R03 — các mẫu dùng List")

- Danh sách `recent` sau 8 lần xem chỉ còn **5 mục mới nhất** `xem-sp-8 … xem-sp-4` nhờ `LTRIM 0 4`.
- `LMOVE jobs processing` chuyển `j2` sang danh sách "đang xử lý" trong **một lệnh nguyên tử**: nếu worker chết giữa chừng, job vẫn nằm trong `processing` để khôi phục — khác với `LPOP` làm mất job.
- `BLPOP lab:list:empty 1` chặn **~1018 ms** rồi trả `null` vì list rỗng. Đây là lý do cả request R03 mất khoảng 1 giây.

![RedisInsight: List lab:list:recent với 5 phần tử](/images/ui/ri-list.png "RedisInsight — List 5 mục mới nhất")

> List phù hợp hàng đợi đơn giản. Cần nhiều consumer group, ack, xem lại lịch sử → dùng **Redis Streams** (bài Pub/Sub vs Streams) hoặc Kafka.

## Set — phần tử duy nhất

```bash
curl -X POST localhost:8080/api/redis/r04/set
```

![Kết quả R04: SADD bỏ trùng, SINTER bạn chung dung/hoa, SDIFF gợi ý khanh, SPOP bốc thăm](/images/results/R04.png "R04 — Set và phép toán tập hợp")

- `SADD ... chi dung giang hoa chi` trả **4** — "chi" lặp lại bị bỏ.
- `SINTER an binh` = **bạn chung** `{dung, hoa}`; `SDIFF binh an` = `{khanh}` → *gợi ý kết bạn* cho An.
- `SMISMEMBER` kiểm tra nhiều phần tử một lần; `SRANDMEMBER` lấy ngẫu nhiên không xoá, `SPOP` lấy ngẫu nhiên **và xoá** (bốc thăm trúng thưởng).

![RedisInsight: Set lab:set:friends:binh](/images/ui/ri-set.png "RedisInsight — Set bạn bè của Bình")

## Bài tập

1. Thiết kế key cho giỏ hàng: mỗi user một Hash `cart:{userId}` với field = productId, value = số lượng. Viết lệnh thêm 2 sản phẩm, tăng số lượng 1 sản phẩm, xoá 1 sản phẩm.
2. Mô phỏng hàng đợi tin cậy bằng `redis-cli`: `LMOVE` một job sang `processing`, "giả vờ" worker chết, rồi viết lệnh khôi phục job về hàng đợi chính.
3. Với Set `tag:redis` và `tag:kafka` chứa id bài viết, lệnh nào lấy bài có **cả hai** tag? Có **ít nhất một** tag?

```quiz
[
  {"q": "Ưu điểm của Hash so với lưu cả object JSON trong String?", "options": ["Nhanh hơn với mọi thao tác", "Đọc/sửa từng field, HINCRBY nguyên tử một field", "Tự động index", "Không tốn bộ nhớ"], "answer": 1, "explain": "Không phải đọc–ghi toàn bộ object khi chỉ đổi một field."},
  {"q": "Lệnh nào giữ đúng 5 phần tử mới nhất của list?", "options": ["LPUSH + LTRIM 0 4", "RPUSH + LRANGE 0 4", "LPOP 5", "LREM 5"], "answer": 0, "explain": "LPUSH thêm vào đầu, LTRIM cắt bỏ phần đuôi."},
  {"q": "Vì sao LMOVE tốt hơn LPOP cho hàng đợi việc?", "options": ["Nhanh hơn", "Job được chuyển nguyên tử sang danh sách processing nên không mất khi worker chết", "Tự động retry", "Có TTL"], "answer": 1, "explain": "Đây là mẫu reliable queue."},
  {"q": "HEXPIRE (Redis 7.4) cho phép gì?", "options": ["TTL cho cả hash", "TTL cho từng field trong hash", "Xoá hash ngay", "Đổi tên field"], "answer": 1, "explain": "Ví dụ field otp tự hết hạn trong hash user."}
]
```
