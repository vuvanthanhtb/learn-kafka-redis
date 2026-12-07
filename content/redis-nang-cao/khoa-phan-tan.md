---
objectives:
  - Hiểu lost update khi nhiều tiến trình cùng đọc–sửa–ghi và vì sao cần khoá phân tán
  - Cài khoá bằng SET NX PX với token ngẫu nhiên và mở khoá an toàn bằng Lua (case R11)
  - Nhận ra giới hạn: khoá hết hạn khi tiến trình còn chạy, fencing token, Redlock
---

## Lost update

50 worker cùng làm: `v = GET counter` → xử lý 3 ms → `SET counter v+1`. Vì đọc và ghi tách rời, nhiều worker đọc cùng một giá trị rồi ghi đè lên nhau.

> Với bộ đếm đơn giản, chỉ cần `INCR` (nguyên tử). Khoá cần thiết khi đoạn "đọc–sửa–ghi" gồm **nhiều bước, nhiều hệ thống** (đọc DB, gọi API, ghi Redis…) mà chỉ một tiến trình được làm tại một thời điểm.

![Khoá phân tán: A SET NX PX được khoá với tokenA; B bị từ chối; khoá hết hạn; B giành được; A unlock bằng tokenA bị Lua từ chối](/images/diagrams/redis-lock.svg "Khoá Redis với token và Lua unlock")

## Cài đặt trong lab

**Giành khoá** — một lệnh nguyên tử, có TTL để không bị khoá vĩnh viễn khi tiến trình chết:

```java
String token = UUID.randomUUID().toString();
redis.opsForValue().setIfAbsent("lab:lock:" + name, token, ttl);   // SET key token NX PX ttl
// không được → ngủ 2–10 ms ngẫu nhiên rồi thử lại tới hết thời gian chờ
```

**Mở khoá** — chỉ xoá khi **token khớp**, kiểm tra và xoá trong **một** script Lua:

```lua
-- unlock.lua
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
```

Nếu viết `GET` rồi `DEL` bằng hai lệnh, giữa hai lệnh khoá có thể hết hạn và tiến trình khác vừa giành được → bạn xoá nhầm khoá của người khác.

## Chạy lab

```bash
curl -X POST 'localhost:8080/api/redis/r11/lock/counter?workers=50&useLock=false'
curl -X POST 'localhost:8080/api/redis/r11/lock/counter?workers=50&useLock=true'
curl -X POST localhost:8080/api/redis/r11/lock/safety
```

![Kết quả R11: không khoá actual 1, mất 49 cập nhật trong 7ms; có khoá actual 50, mất 0 trong 193ms; trace an toàn của khoá](/images/results/R11.png "R11 — có và không có khoá; kịch bản khoá hết hạn")

| | Kỳ vọng | Thực tế | Mất cập nhật | Thời gian |
|---|---|---|---|---|
| Không khoá | 50 | **1** | **49** | 7 ms |
| Có khoá | 50 | **50** | 0 | 193 ms |

- Không khoá: 50 virtual thread gần như cùng lúc đọc `0` và cùng ghi `1` → mất **49/50** cập nhật.
- Có khoá: đúng 50, nhưng chậm hơn ~27 lần vì các worker phải xếp hàng (50 × ~3 ms + thời gian chờ). **Khoá là để đúng, không phải để nhanh** — giữ đoạn khoá càng ngắn càng tốt.

### Kịch bản an toàn (`/lock/safety`)

1. A giành khoá `order-42` với TTL 1 500 ms → nhận token.
2. B thử giành → `false` (A đang giữ).
3. B mở khoá bằng token sai → Lua **không xoá** (`false`). `PTTL` còn ~1 495 ms.
4. A "bị treo" (GC dài, mạng chậm)… khoá **hết hạn**.
5. Sau 1,6 s, B giành được khoá với token mới.
6. A tỉnh dậy, mở khoá bằng token A → **không xoá khoá của B** (`false`) — token đã cứu chúng ta.
7. B mở khoá bằng token B → `true`.

## Giới hạn cần biết

- **Bước 4 vẫn nguy hiểm**: A tỉnh dậy có thể **tiếp tục ghi** dữ liệu trong khi B cũng đang giữ khoá. Token chỉ ngăn xoá nhầm, không ngăn A làm việc. Giải pháp:
  - **Gia hạn khoá** (watchdog) khi còn đang làm — như Redisson.
  - **Fencing token**: mỗi lần giành khoá nhận một số tăng dần (`INCR`); hệ thống lưu trữ từ chối ghi có số nhỏ hơn số đã thấy.
- **Một node Redis** là điểm lỗi đơn; failover sang replica có thể làm mất khoá (replication bất đồng bộ). Redlock (nhiều node độc lập) giảm rủi ro nhưng vẫn gây tranh cãi — dữ liệu cực kỳ quan trọng nên dựa vào ràng buộc của DB (unique, optimistic locking).

## Bài tập

1. Thay đoạn đọc–sửa–ghi bằng `INCR` và chạy `useLock=false`. Kết quả?
2. Đặt TTL khoá 1 ms trong `counterDemo` (nhỏ hơn thời gian xử lý 3 ms). Chạy lại và giải thích `lostUpdates`.
3. Thêm fencing token: `INCR lab:lock:counter:fence` khi giành khoá, và chỉ `SET counter` nếu token ≥ giá trị lớn nhất đã ghi (gợi ý: Lua).

```quiz
[
  {"q": "Vì sao khoá cần TTL?", "options": ["Để tăng tốc", "Để khoá tự mở nếu tiến trình giữ khoá chết", "Bắt buộc của SET", "Để đếm số lần giành khoá"], "answer": 1, "explain": "Không có TTL, tiến trình chết sẽ để khoá vĩnh viễn."},
  {"q": "Vì sao mở khoá phải kiểm tra token bằng Lua?", "options": ["Lua nhanh hơn", "GET và DEL tách rời có thể xoá nhầm khoá mà tiến trình khác vừa giành", "Redis không có DEL", "Để mã hoá token"], "answer": 1, "explain": "Kiểm tra và xoá phải nguyên tử."},
  {"q": "Không dùng khoá, 50 worker đọc–sửa–ghi cho kết quả 1. Hiện tượng này gọi là?", "options": ["Deadlock", "Lost update", "Phantom read", "Cache miss"], "answer": 1, "explain": "Các ghi đè lên nhau."},
  {"q": "Fencing token giải quyết vấn đề gì?", "options": ["Khoá chậm", "Tiến trình cũ (khoá đã hết hạn) vẫn ghi dữ liệu sau khi tiến trình mới giữ khoá", "Redis hết RAM", "Mất kết nối"], "answer": 1, "explain": "Hệ thống lưu trữ từ chối ghi có token cũ."}
]
```
