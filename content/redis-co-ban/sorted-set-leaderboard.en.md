---
objectives:
  - Understand Sorted Sets: unique members with scores, always kept sorted by score
  - Build a real-time leaderboard with ZINCRBY, ZREVRANGE, ZREVRANK (case R05)
  - Know score-range and rank queries: ZCOUNT, ZRANGEBYSCORE, ZREMRANGEBYRANK, ZPOPMAX
---

## Sorted Set (ZSET)

Each member has a **score** (a double). Redis keeps a ZSET sorted by score using a skip list + hash table, so:

- Add/update a score: O(log N) — `ZADD`, `ZINCRBY`.
- Get one player's rank: O(log N) — `ZRANK` / `ZREVRANK`.
- Get the top K: O(log N + K) — `ZREVRANGE 0 K-1`.

In SQL, "player X's rank" usually needs `COUNT(*) WHERE score > ...` over the whole table; with a ZSET it is one command taking microseconds.

## Case R05 — leaderboard

```java
public Map<String, Object> addPoints(String player, double points) {
    Double score = redis.opsForZSet().incrementScore(KEY, player, points);   // ZINCRBY
    return Map.of("player", player, "score", score, "rank", rank(player));
}
public Map<String, Object> player(String player) {
    Long r = redis.opsForZSet().reverseRank(KEY, player);                    // ZREVRANK (0 = first place)
    ...
    out.put("around", redis.opsForZSet().reverseRange(KEY, Math.max(0, r - 1), r + 1)); // neighbours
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

![R05 result: ZADD/ZINCRBY/ZREVRANGE… trace; leaderboard an 90, binh 80, chi 65; chi ranks 3rd, around binh/chi](/images/results/R05.png "R05 — ZSET command demo and the REST leaderboard")

The demo part (fixed random seed `Random(42)`):

- `ZINCRBY 25 an` → `55.0`; top 3 is `dung=84, giang=70, binh=63`; `ZREVRANK an = 3` means **4th place** (0-based).
- `ZCOUNT 50 100` = 4 players with scores in [50, 100]; `ZRANGEBYSCORE 0 40` = the three low scorers.
- `ZREMRANGEBYRANK 0 2` removes the 3 **lowest-ranked** players (rank ascends with score), `ZPOPMAX` takes and removes the top one.

The REST leaderboard part:

- An gets 50 then 40 → **90**, overtaking Bình (80) for 1st place. Each update returns the new rank immediately.
- `GET .../leaderboard/chi` → rank 3, `around = [binh, chi]` — the "who's just ahead of you" view common in games.

![RedisInsight: ZSET lab:zset:leaderboard with members and scores](/images/ui/ri-zset-leaderboard.png "RedisInsight — leaderboard in a Sorted Set")

## Practical tips

- **Ties**: members with equal scores are ordered lexicographically. To rank "whoever got there first" higher, encode time in the fractional part: `score = points + (1 - ts/1e13)`.
- **Weekly/monthly boards**: one key per period (`lb:2026-w49`) with `EXPIRE`; combine periods with `ZUNIONSTORE`.
- ZSETs also serve as **delay queues** (score = run time) and **sliding windows** for rate limiting (lesson R12).

## Exercises

1. Add points for 1,000 random players with a curl loop; time `GET /leaderboard?top=10`.
2. Write the command that returns players scoring 60 to 85, highest first (hint: `ZRANGE key 85 60 BYSCORE REV WITHSCORES`).
3. Design a daily + all-time leaderboard: each update must change both. How do you keep the two in sync? (Hint: pipeline/MULTI or Lua.)

```quiz
[
  {"q": "ZREVRANK returns 0. What does that mean?", "options": ["No players", "The player is first (highest score)", "The score is 0", "Last place"], "answer": 1, "explain": "ZREVRANK counts from 0 in descending score order."},
  {"q": "What is the complexity of ZINCRBY?", "options": ["O(1)", "O(log N)", "O(N)", "O(N log N)"], "answer": 1, "explain": "The member's position in the skip list must be updated."},
  {"q": "Who does ZREMRANGEBYRANK key 0 2 remove?", "options": ["The 3 highest scorers", "The 3 lowest scorers", "The player at rank 2", "Everyone"], "answer": 1, "explain": "Rank (non-REV) ascends with score."},
  {"q": "Which of these is NOT a good fit for a Sorted Set?", "options": ["Leaderboards", "Delay queues by run time", "Sliding-window rate limits", "Storing large image files"], "answer": 3, "explain": "Redis lives in RAM; don't use it for large blobs."}
]
```
