---
objectives:
  - Hiểu Sorted Set: phần tử duy nhất kèm điểm số, luôn được sắp xếp theo điểm
  - Xây bảng xếp hạng thời gian thực với ZINCRBY, ZREVRANGE, ZREVRANK (case R05)
  - Biết các truy vấn theo khoảng điểm và theo hạng: ZCOUNT, ZRANGEBYSCORE, ZREMRANGEBYRANK, ZPOPMAX
---

## Sorted Set (ZSET)

Mỗi phần tử có một **score** (số thực). Redis giữ ZSET sắp xếp theo score bằng skip list + hash table, nên:

- Thêm/cập nhật điểm: O(log N) — `ZADD`, `ZINCRBY`.
- Lấy hạng của một người: O(log N) — `ZRANK` / `ZREVRANK`.
- Lấy top-K: O(log N + K) — `ZREVRANGE 0 K-1`.

Với SQL, "hạng của người chơi X" thường cần `COUNT(*) WHERE score > ...` trên cả bảng; với ZSET đây là một lệnh vài micro giây.

## Case R05 — bảng xếp hạng

```java
public Map<String, Object> addPoints(String player, double points) {
    Double score = redis.opsForZSet().incrementScore(KEY, player, points);   // ZINCRBY
    return Map.of("player", player, "score", score, "rank", rank(player));
}
public Map<String, Object> player(String player) {
    Long r = redis.opsForZSet().reverseRank(KEY, player);                    // ZREVRANK (0 = hạng nhất)
    ...
    out.put("around", redis.opsForZSet().reverseRange(KEY, Math.max(0, r - 1), r + 1)); // người xung quanh
}
```

```bash
curl -X POST localhost:8080/api/redis/r05/demo
curl -X POST 'localhost:8080/api/redis/r05/leaderboard/an?points=50'
curl -X POST 'localhost:8080/api/redis/r05/leaderboard/binh?points=80'
curl -X POST 'localhost:8080/api/redis/r05/leaderboard/chi?points=65'
curl -X POST 'localhost:8080/api/redis/r05/leaderboard/an?points=40'
curl localhost:8080/api/redis/r05/leaderboard
curl localhost:8080/api/redis/r05/leaderboard/chi
```

![Kết quả R05: trace ZADD/ZINCRBY/ZREVRANGE…; bảng xếp hạng an 90, binh 80, chi 65; chi hạng 3, around binh/chi](/images/results/R05.png "R05 — demo lệnh ZSET và bảng xếp hạng qua REST")

Phân tích phần demo (seed ngẫu nhiên cố định `Random(42)`):

- `ZINCRBY 25 an` → `55.0`; top 3 là `dung=84, giang=70, binh=63`; `ZREVRANK an = 3` nghĩa là **hạng 4** (đếm từ 0).
- `ZCOUNT 50 100` = 4 người có điểm trong [50, 100]; `ZRANGEBYSCORE 0 40` = ba người điểm thấp.
- `ZREMRANGEBYRANK 0 2` xoá 3 người **hạng thấp nhất** (rank tăng dần theo score), `ZPOPMAX` lấy và xoá người cao nhất.

Phần bảng xếp hạng REST:

- An được cộng 50 rồi 40 → **90**, vượt Bình (80) lên hạng 1. Mỗi lần cộng điểm trả về hạng mới ngay lập tức.
- `GET .../leaderboard/chi` → hạng 3, `around = [binh, chi]` — kiểu "bạn đang đứng sau ai" thường thấy trong game.

![RedisInsight: ZSET lab:zset:leaderboard với member và score](/images/ui/ri-zset-leaderboard.png "RedisInsight — bảng xếp hạng trong Sorted Set")

## Mẹo thực tế

- **Bằng điểm**: ZSET sắp các member cùng score theo thứ tự từ điển. Muốn "ai đạt trước xếp trên", mã hoá thời gian vào phần thập phân: `score = points + (1 - ts/1e13)`.
- **Bảng theo tuần/tháng**: mỗi kỳ một key (`lb:2026-w49`) kèm `EXPIRE`; tổng hợp nhiều kỳ bằng `ZUNIONSTORE`.
- ZSET còn dùng làm **hàng đợi trễ** (score = thời điểm chạy) và **cửa sổ trượt** cho rate limit (bài R12).

## Bài tập

1. Cộng điểm cho 1 000 người chơi ngẫu nhiên bằng vòng lặp curl; đo thời gian `GET /leaderboard?top=10`.
2. Viết lệnh lấy những người có điểm từ 60 đến 85, sắp giảm dần (gợi ý: `ZRANGE key 85 60 BYSCORE REV WITHSCORES`).
3. Thiết kế bảng xếp hạng ngày + tổng: mỗi lần cộng điểm phải cập nhật cả hai. Làm sao để hai lệnh này không bị lệch nhau? (Gợi ý: pipeline/MULTI hoặc Lua.)

```quiz
[
  {"q": "ZREVRANK trả về 0 nghĩa là?", "options": ["Không có người chơi", "Người chơi đứng hạng nhất (điểm cao nhất)", "Điểm bằng 0", "Hạng cuối"], "answer": 1, "explain": "ZREVRANK đếm từ 0 theo score giảm dần."},
  {"q": "Độ phức tạp của ZINCRBY là?", "options": ["O(1)", "O(log N)", "O(N)", "O(N log N)"], "answer": 1, "explain": "Cần cập nhật vị trí trong skip list."},
  {"q": "ZREMRANGEBYRANK key 0 2 xoá ai?", "options": ["3 người điểm cao nhất", "3 người điểm thấp nhất", "Người hạng 2", "Toàn bộ"], "answer": 1, "explain": "Rank (không REV) tăng dần theo score."},
  {"q": "Sorted Set KHÔNG phù hợp cho việc nào sau đây?", "options": ["Bảng xếp hạng", "Hàng đợi trễ theo thời điểm", "Cửa sổ trượt rate limit", "Lưu file ảnh dung lượng lớn"], "answer": 3, "explain": "Redis là RAM; không dùng cho blob lớn."}
]
```
