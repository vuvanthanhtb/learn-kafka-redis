---
objectives:
  - Dùng MULTI/EXEC + WATCH cho optimistic locking và hiểu Redis transaction "không có rollback" (case R15)
  - Giảm round-trip mạng bằng pipelining và đo tốc độ (case R16)
  - Viết Lua script nguyên tử cho flash sale, chống bán vượt và mua trùng (case R17)
  - Chọn đúng công cụ giữa MULTI, pipeline và Lua
---

## MULTI/EXEC + WATCH — R15

`MULTI` mở hàng đợi lệnh; `EXEC` chạy **liền mạch** mọi lệnh đã xếp (không lệnh của client khác chen giữa). Nhưng các lệnh trong `MULTI` **không đọc được kết quả của nhau** — muốn "đọc rồi quyết định" phải kết hợp `WATCH`:

- `WATCH A` → nếu A bị client khác sửa trước khi `EXEC`, **EXEC bị huỷ** (trả `null`) → ứng dụng thử lại. Đây là **optimistic locking**.

```java
ops.watch(A);
long balance = Long.parseLong(ops.opsForValue().get(A));
if (balance < amount) { ops.unwatch(); return null; }
ops.multi();
ops.opsForValue().decrement(A, amount);
ops.opsForValue().increment(B, amount);
return ops.exec();                       // null/rỗng nếu A đã bị sửa → vòng lặp thử lại
```

```bash
curl -X POST 'localhost:8080/api/redis/r15/transaction?conflict=true'
```

![Kết quả R15: lần 1 EXEC bị huỷ vì client khác INCRBY A 5; lần 2 thành công [75, 30]; MULTI với lệnh lỗi vẫn ghi lab:tx:after](/images/results/R15.png "R15 — WATCH phát hiện xung đột; Redis transaction không rollback")

1. `SET A 100, B 0`. Lần 1: sau khi ta `WATCH A`, một client khác `INCRBY A 5` → `EXEC` **bị huỷ**.
2. Lần 2: đọc lại A = 105, chuyển 30 → `EXEC` trả `[75, 30]`. Cuối cùng `A = 75, B = 30` — không mất khoản +5 của client khác.
3. **Không có rollback**: trong `MULTI`, `INCR lab:tx:text` lỗi (giá trị "abc" không phải số) nhưng `SET lab:tx:after` **vẫn được ghi**. Redis chỉ huỷ toàn bộ khi lỗi cú pháp lúc xếp hàng; lỗi lúc chạy thì các lệnh khác vẫn chạy.

## Pipelining — R16

Mỗi lệnh Redis tốn một round-trip mạng (RTT). Redis xử lý `INCR` trong vài trăm nano giây, nhưng RTT tới server có thể 0,05–1 ms → **thời gian chủ yếu là chờ mạng**. Pipeline gửi nhiều lệnh liền một mạch rồi đọc tất cả phản hồi một lần.

```java
// tuần tự: 5 000 round-trip
for (int i = 0; i < ops; i++) redis.opsForValue().increment(key1);

// pipeline: gửi 5 000 lệnh, đọc 5 000 phản hồi
var results = redis.executePipelined((RedisCallback<Object>) c -> {
    for (int i = 0; i < ops; i++) c.stringCommands().incr(k);
    return null;
});
```

```bash
curl -X POST 'localhost:8080/api/redis/r16/pipeline?ops=5000'
```

![Kết quả R16: 5000 lệnh tuần tự 263ms, pipeline 52ms, nhanh gấp 5,1 lần; cả hai key đều bằng 5000](/images/results/R16.png "R16 — tuần tự và pipeline")

- Tuần tự **263 ms**, pipeline **52 ms** → nhanh **×5,1**, cả hai key đều đạt 5 000. Redis ở cùng máy (RTT rất nhỏ); qua mạng thật hệ số này thường **lớn hơn nhiều** (×10–×50).
- Pipeline **không nguyên tử**: lệnh của client khác có thể chen giữa. Nó chỉ tối ưu mạng.
- Pipeline quá lớn tốn bộ nhớ đệm ở cả client và server — chia lô vài trăm tới vài nghìn lệnh. Bài C03 dùng pipeline để ghi cả lô page view từ Kafka.

## Lua script — R17 flash sale

Bài toán: 10 sản phẩm, 100 request đồng thời, mỗi người chỉ được mua một lần. Cách "ngây thơ":

```java
if (SISMEMBER buyers user) return -2;          // đã mua
long stock = GET stock;
if (stock <= 0) return -1;                      // hết hàng
Thread.sleep(2);                                // khoảng hở giữa kiểm tra và trừ
DECR stock; SADD buyers user;
```

Giữa "kiểm tra" và "trừ" có khoảng hở → nhiều request cùng thấy còn hàng. Lua gộp tất cả thành **một bước nguyên tử** trên server:

```lua
-- flash_sale.lua: KEYS[1] = tồn kho, KEYS[2] = set người đã mua; ARGV[1] = userId, ARGV[2] = số lượng
if redis.call('SISMEMBER', KEYS[2], ARGV[1]) == 1 then return -2 end
local stock = tonumber(redis.call('GET', KEYS[1]) or '0')
local qty = tonumber(ARGV[2])
if stock < qty then return -1 end
redis.call('DECRBY', KEYS[1], qty)
redis.call('SADD', KEYS[2], ARGV[1])
return stock - qty
```

```bash
curl -X POST 'localhost:8080/api/redis/r17/flash-sale?stock=10&requests=100&atomic=false'
curl -X POST 'localhost:8080/api/redis/r17/flash-sale?stock=10&requests=100&atomic=true'
```

![Kết quả R17: không nguyên tử bán 100, tồn kho -90, oversold; Lua bán đúng 10, 80 hết hàng, 10 mua trùng, tồn kho 0](/images/results/R17.png "R17 — bán vượt và cách Lua chặn nó")

| | Đã bán | Hết hàng | Mua trùng | Tồn kho cuối | Bán vượt? |
|---|---|---|---|---|---|
| GET rồi DECR | **100** | 0 | 0 | **−90** | **Có** |
| Lua | **10** | 80 | 10 | 0 | Không |

- Cách ngây thơ bán **100/10** sản phẩm, tồn kho âm 90, và không phát hiện được người mua trùng (cả 20 người lặp lại đều lọt qua).
- Lua bán **đúng 10**; 80 request nhận "hết hàng"; **10** request bị chặn vì người đó đã mua.

![RedisInsight: Set lab:sale:buyers với đúng 10 người mua](/images/ui/ri-sale-buyers.png "lab:sale:buyers — 10 người mua thành công")

Lưu ý khi dùng Lua:

- Script **chặn toàn bộ Redis** khi chạy — giữ nó ngắn, không vòng lặp lớn.
- Mọi key script đụng tới phải truyền qua `KEYS` (bắt buộc với Redis Cluster: các key phải cùng slot, dùng hash tag `{sale}`).
- Spring gửi script bằng `EVALSHA` (theo SHA1) và tự `EVAL` lại nếu server chưa có.
- Redis 7+ có **Functions** (`FUNCTION LOAD`) — thư viện script lưu bền trên server.

## Chọn công cụ nào?

| Nhu cầu | Công cụ |
|---|---|
| Nhiều lệnh độc lập, chỉ cần nhanh | **Pipeline** |
| Nhiều lệnh ghi phải chạy liền mạch, không cần đọc giữa chừng | **MULTI/EXEC** |
| Đọc → quyết định → ghi, ít xung đột | **WATCH + MULTI/EXEC** (retry khi xung đột) |
| Đọc → quyết định → ghi, nhiều xung đột / logic phức tạp | **Lua script** |

## Bài tập

1. Chạy R16 với `ops=100` và `ops=50000`. Vẽ hệ số tăng tốc theo số lệnh.
2. Sửa R17 để mỗi người được mua tối đa 2 sản phẩm (gợi ý: Hash `user → số lượng` thay cho Set).
3. Viết lại phần chuyển tiền A → B của R15 bằng Lua. So sánh độ phức tạp.

```quiz
[
  {"q": "WATCH A rồi client khác sửa A trước EXEC. Kết quả?", "options": ["EXEC chạy bình thường", "EXEC bị huỷ, trả null", "Redis báo lỗi cú pháp", "A bị khoá"], "answer": 1, "explain": "Optimistic locking: ứng dụng thử lại."},
  {"q": "Trong MULTI, một lệnh lỗi lúc chạy (INCR trên chuỗi). Lệnh khác thì sao?", "options": ["Bị rollback", "Vẫn được thực thi", "Không được xếp hàng", "Redis restart"], "answer": 1, "explain": "Redis transaction không có rollback."},
  {"q": "Pipeline tăng tốc nhờ?", "options": ["Chạy lệnh song song trên nhiều luồng", "Giảm số round-trip mạng", "Nén dữ liệu", "Bỏ qua kiểm tra quyền"], "answer": 1, "explain": "Gửi nhiều lệnh một lần, đọc phản hồi một lần."},
  {"q": "Vì sao cách GET rồi DECR bán vượt 100/10?", "options": ["Redis lỗi", "Có khoảng hở giữa kiểm tra và trừ, nhiều request cùng thấy còn hàng", "Do pipeline", "Do TTL"], "answer": 1, "explain": "Lua gộp kiểm tra + trừ thành một bước nguyên tử."}
]
```
