---
objectives:
  - Đếm số phần tử khác nhau bằng HyperLogLog với bộ nhớ cố định ~12 KB và hiểu sai số (case R06)
  - Dùng Bitmap để điểm danh hàng triệu user với vài KB, đếm và giao/hợp bằng BITCOUNT, BITOP (case R07)
  - Lưu toạ độ, tính khoảng cách và tìm địa điểm quanh một điểm bằng Geo (case R08)
---

## HyperLogLog — đếm unique gần đúng

Bài toán: đếm số **visitor khác nhau** mỗi ngày. Dùng Set thì chính xác nhưng bộ nhớ tăng theo số phần tử. HyperLogLog (HLL) dùng một cấu trúc xác suất **cố định tối đa ~12 KB**, sai số chuẩn ~**0,81%**, và **gộp được** nhiều HLL (`PFMERGE`) mà không đếm trùng.

```java
addRange("lab:hll:day1", 0, n * 3 / 4);      // visitor 0..14 999
addRange("lab:hll:day2", n / 4, n);          // visitor 5 000..19 999 → giao nhau 50%
hll.union("lab:hll:week", "lab:hll:day1", "lab:hll:day2");   // PFMERGE
```

```bash
curl -X POST 'localhost:8080/api/redis/r06/hyperloglog?unique=20000'
```

![Kết quả R06: PFCOUNT day1 15098, day2 15054, week 20241 (sai 1.21%); HLL 14 392 bytes vs Set 1 193 336 bytes](/images/results/R06.png "R06 — HyperLogLog so với Set chính xác")

- Ngày 1 thực có 15 000 → HLL báo **15 098**; ngày 2: **15 054**; cả tuần thực có 20 000 khác nhau → **20 241**, sai **1,21%** (trong khoảng ±2 lần sai số chuẩn).
- `PFMERGE` **không** cộng 15 098 + 15 054: nó hợp hai cấu trúc nên phần giao nhau 10 000 visitor chỉ được đếm một lần.
- Bộ nhớ: HLL **14 392 byte** so với Set chính xác **1 193 336 byte** — nhỏ hơn ~83 lần, và HLL không lớn thêm dù có 20 triệu visitor.

RedisInsight hiển thị key HLL như một String (dữ liệu nhị phân bắt đầu bằng `HYLL`) — đúng như R20 báo `type = string`:

![RedisInsight: key lab:hll:week kiểu String chứa dữ liệu HyperLogLog](/images/ui/ri-hll.png "HyperLogLog thực chất là một String đặc biệt")

## Bitmap — một bit cho mỗi user

Bitmap là String được thao tác theo bit: bit thứ `userId` = 1 nếu user đã điểm danh. 10 000 user chỉ cần 10 000 / 8 = **1 250 byte**.

```bash
curl -X POST localhost:8080/api/redis/r07/bitmap
```

![Kết quả R07: BITCOUNT d1 5892, d2 6000, d3 5952; AND 3 ngày 2099; OR 9344; STRLEN 1250](/images/results/R07.png "R07 — điểm danh 10 000 user trong 3 ngày")

- Mỗi ngày ~60% user điểm danh (5 892 / 6 000 / 5 952).
- `BITOP AND` ba ngày → **2 099** user điểm danh **đủ 3 ngày** (≈ 0,6³ × 10 000 = 2 160, khớp xác suất).
- `BITOP OR` → **9 344** user có **ít nhất 1 ngày** (≈ 1 − 0,4³ = 93,6%).
- Lưu ý quy ước: bit offset 0 là **bit cao nhất** của byte đầu tiên. Lab dựng bitmap trong Java rồi `SET` một lần thay cho ~6 000 lệnh `SETBIT`.

## Geo — tìm quanh đây

Geo lưu (kinh độ, vĩ độ) bằng geohash 52 bit làm score của một Sorted Set — vì thế RedisInsight hiển thị key Geo như một ZSET.

```java
redis.opsForGeo().add(KEY, PLACES);                                    // GEOADD
redis.opsForGeo().distance(KEY, "Hồ Gươm", "Hồ Tây", Metrics.KILOMETERS); // GEODIST
redis.opsForGeo().search(KEY, GeoReference.fromCoordinate(lon, lat),
        new Distance(km, Metrics.KILOMETERS),
        GeoSearchCommandArgs.newGeoSearchArgs().includeDistance().includeCoordinates().sortAscending().limit(limit));
```

```bash
curl -X POST localhost:8080/api/redis/r08/geo
curl 'localhost:8080/api/redis/r08/geo/nearby?lon=105.85&lat=21.03&km=2'
```

![Kết quả R08: GEODIST Hồ Gươm–Hồ Tây 4.78 km; GEOSEARCH 2 km quanh Hồ Gươm; nearby quanh (105.85, 21.03)](/images/results/R08.png "R08 — 8 địa điểm Hà Nội")

- Hồ Gươm → Hồ Tây: **4,78 km** (đường chim bay).
- Trong bán kính 2 km quanh Hồ Gươm: Nhà hát Lớn 0,74 km, Cầu Long Biên 1,73 km, Văn Miếu 1,74 km — Lăng Bác, Hồ Tây, Keangnam, Times City nằm ngoài.
- `GEOHASH` trả chuỗi như `w7er8mdk4x0` — có thể dùng để chia ô bản đồ.

![RedisInsight: key lab:geo:hanoi hiển thị như ZSET với score là geohash](/images/ui/ri-geo.png "RedisInsight — Geo thực chất là Sorted Set")

## Chọn cấu trúc nào?

| Nhu cầu | Cấu trúc | Bộ nhớ | Chính xác |
|---|---|---|---|
| Đếm unique, không cần biết là ai | HyperLogLog | ≤ 12 KB | ~99% |
| Biết chính xác ai, id là số nguyên dày | Bitmap | N/8 byte | 100% |
| Biết chính xác ai, id thưa/chuỗi | Set | tỉ lệ số phần tử | 100% |
| Tìm theo vị trí | Geo | như ZSET | ~0,6 m |

## Bài tập

1. Chạy R06 với `unique=1000000`. Bộ nhớ HLL thay đổi thế nào? Sai số?
2. Với Bitmap, user có id = 4 tỷ thì key chiếm bao nhiêu byte? Khi nào nên chuyển sang Set hoặc HLL?
3. Gọi `nearby` với toạ độ nhà/trường của bạn (trong Hà Nội) và `km=5`.

```quiz
[
  {"q": "HyperLogLog phù hợp nhất cho bài toán nào?", "options": ["Danh sách chính xác user đã mua hàng", "Đếm xấp xỉ số visitor khác nhau với bộ nhớ cố định", "Bảng xếp hạng", "Hàng đợi việc"], "answer": 1, "explain": "HLL chỉ trả về số lượng, không liệt kê phần tử."},
  {"q": "Vì sao PFMERGE day1 day2 cho ~20 000 chứ không phải ~30 000?", "options": ["Do sai số", "Vì hợp hai HLL, visitor xuất hiện cả hai ngày chỉ đếm một lần", "Vì day2 bị ghi đè", "Vì PFMERGE chia đôi"], "answer": 1, "explain": "Hai ngày giao nhau 10 000 visitor."},
  {"q": "BITOP AND trên bitmap 3 ngày rồi BITCOUNT cho biết?", "options": ["Số user điểm danh ít nhất 1 ngày", "Số user điểm danh đủ cả 3 ngày", "Tổng lượt điểm danh", "Số byte của bitmap"], "answer": 1, "explain": "AND giữ bit = 1 chỉ khi cả ba ngày đều 1."},
  {"q": "Redis lưu dữ liệu Geo bằng cấu trúc nào bên dưới?", "options": ["Hash", "List", "Sorted Set với score là geohash", "Stream"], "answer": 2, "explain": "Nên có thể dùng ZRANGE, ZREM trên key Geo."}
]
```
