/*
 * learn-kafka-redis
 * Copyright (c) 2026 Vũ Văn Thanh
 * Licensed under the MIT License. See LICENSE file in the project root.
 */
// Danh mục 41 tình huống của lab kafka-redis-lab (https://github.com/vuvanthanhtb/kafka-redis-lab).
// Ảnh kết quả của mỗi case nằm ở (public/images/results/<id>.png).

export type LabCase = {
  id: string;
  group: "kafka" | "redis" | "combo";
  title: string;
  titleEn: string;
  call: string;
  observe?: string;
};

export const labCases: LabCase[] = [
  { id: "K01", group: "kafka", title: "Gửi/nhận cơ bản", titleEn: "Basic send/receive", call: "POST /api/kafka/k01/basic?message=hi", observe: "kafka.k01" },
  { id: "K02", group: "kafka", title: "Key → partition, thứ tự theo key", titleEn: "Key → partition, per-key ordering", call: "POST /api/kafka/k02/orders?customers=4&perCustomer=5", observe: "kafka.k02" },
  { id: "K03", group: "kafka", title: "Gửi sync / async / fire-and-forget / chỉ định partition", titleEn: "Sync / async / fire-and-forget / pinned partition", call: "POST /api/kafka/k03/send?mode=sync", observe: "kafka.k03" },
  { id: "K04", group: "kafka", title: "Header", titleEn: "Headers", call: "POST /api/kafka/k04/headers", observe: "kafka.k04" },
  { id: "K05", group: "kafka", title: "Consumer group: chia tải & broadcast", titleEn: "Consumer groups: load sharing & broadcast", call: "POST /api/kafka/k05/broadcast?count=9", observe: "kafka.k05" },
  { id: "K06", group: "kafka", title: "Batch listener", titleEn: "Batch listener", call: "POST /api/kafka/k06/batch?count=300", observe: "kafka.k06" },
  { id: "K07", group: "kafka", title: "Commit offset thủ công, nack", titleEn: "Manual offset commit, nack", call: "POST /api/kafka/k07/manual-ack?message=nack-me", observe: "kafka.k07" },
  { id: "K08", group: "kafka", title: "Retry chặn + Dead Letter Topic, poison pill", titleEn: "Blocking retry + DLT, poison pill", call: "POST /api/kafka/k08/retry?message=fail-1", observe: "kafka.k08" },
  { id: "K09", group: "kafka", title: "Retry topic không chặn (@RetryableTopic)", titleEn: "Non-blocking retry topics", call: "POST /api/kafka/k09/payments?failTimes=2", observe: "kafka.k09" },
  { id: "K10", group: "kafka", title: "Transaction & exactly-once", titleEn: "Transactions & exactly-once", call: "POST /api/kafka/k10/tx?fail=true", observe: "kafka.k10" },
  { id: "K11", group: "kafka", title: "Request/Reply", titleEn: "Request/Reply", call: "GET /api/kafka/k11/quote?symbol=FPT&quantity=10" },
  { id: "K12", group: "kafka", title: "Lọc bản ghi (RecordFilterStrategy)", titleEn: "Record filtering", call: "POST /api/kafka/k12/filter", observe: "kafka.k12" },
  { id: "K13", group: "kafka", title: "Nhiều kiểu message trên một topic", titleEn: "Multiple types on one topic", call: "POST /api/kafka/k13/notifications", observe: "kafka.k13" },
  { id: "K14", group: "kafka", title: "Replay bằng seek", titleEn: "Replay with seek", call: "POST /api/kafka/k14/replay?from=beginning", observe: "kafka.k14" },
  { id: "K15", group: "kafka", title: "Kafka Streams word count", titleEn: "Kafka Streams word count", call: "POST /api/kafka/k15/text?text=...", observe: "kafka.k15" },
  { id: "K16", group: "kafka", title: "Admin: topic, group, lag", titleEn: "Admin: topics, groups, lag", call: "GET /api/kafka/k16/groups/lab-orders/lag" },
  { id: "K17", group: "kafka", title: "Log compaction + tombstone", titleEn: "Log compaction + tombstones", call: "PUT /api/kafka/k17/compacted/{key}?value=", observe: "kafka.k17" },
  { id: "K18", group: "kafka", title: "Gán partition thủ công, vòng đời container", titleEn: "Manual assignment, container lifecycle", call: "POST /api/kafka/containers/k18-partition0/start", observe: "kafka.k18" },
  { id: "R01", group: "redis", title: "String: TTL, NX/XX, INCR, JSON", titleEn: "Strings: TTL, NX/XX, INCR, JSON", call: "POST /api/redis/r01/strings" },
  { id: "R02", group: "redis", title: "Hash, TTL từng field", titleEn: "Hashes, per-field TTL", call: "POST /api/redis/r02/hash" },
  { id: "R03", group: "redis", title: "List: queue, stack, LMOVE, BLPOP", titleEn: "Lists: queue, stack, LMOVE, BLPOP", call: "POST /api/redis/r03/list" },
  { id: "R04", group: "redis", title: "Set: giao, hợp, hiệu", titleEn: "Sets: intersection, union, difference", call: "POST /api/redis/r04/set" },
  { id: "R05", group: "redis", title: "Sorted Set: bảng xếp hạng", titleEn: "Sorted sets: leaderboard", call: "POST /api/redis/r05/leaderboard/{player}?points=10" },
  { id: "R06", group: "redis", title: "HyperLogLog", titleEn: "HyperLogLog", call: "POST /api/redis/r06/hyperloglog?unique=20000" },
  { id: "R07", group: "redis", title: "Bitmap", titleEn: "Bitmaps", call: "POST /api/redis/r07/bitmap" },
  { id: "R08", group: "redis", title: "Geo", titleEn: "Geo", call: "GET /api/redis/r08/geo/nearby?lon=105.85&lat=21.03&km=2" },
  { id: "R09", group: "redis", title: "Spring Cache", titleEn: "Spring Cache", call: "GET /api/redis/r09/products/1" },
  { id: "R10", group: "redis", title: "Cache-aside viết tay", titleEn: "Hand-written cache-aside", call: "GET /api/redis/r10/cache-aside/2" },
  { id: "R11", group: "redis", title: "Khoá phân tán", titleEn: "Distributed lock", call: "POST /api/redis/r11/lock/counter?workers=50&useLock=true" },
  { id: "R12", group: "redis", title: "Rate limit", titleEn: "Rate limiting", call: "POST /api/redis/r12/rate-limit/{algo}/burst" },
  { id: "R13", group: "redis", title: "Pub/Sub", titleEn: "Pub/Sub", call: "POST /api/redis/r13/publish?channel=lab:news:sport&message=goal", observe: "redis.r13" },
  { id: "R14", group: "redis", title: "Streams + consumer group", titleEn: "Streams + consumer groups", call: "POST /api/redis/r14/stream?note=fail", observe: "redis.r14" },
  { id: "R15", group: "redis", title: "MULTI/EXEC + WATCH", titleEn: "MULTI/EXEC + WATCH", call: "POST /api/redis/r15/transaction?conflict=true" },
  { id: "R16", group: "redis", title: "Pipelining", titleEn: "Pipelining", call: "POST /api/redis/r16/pipeline?ops=5000" },
  { id: "R17", group: "redis", title: "Lua flash sale", titleEn: "Lua flash sale", call: "POST /api/redis/r17/flash-sale?atomic=true" },
  { id: "R18", group: "redis", title: "Keyspace notification", titleEn: "Keyspace notifications", call: "POST /api/redis/r18/expire?seconds=3", observe: "redis.r18" },
  { id: "R19", group: "redis", title: "Spring Data Redis Repository", titleEn: "Spring Data Redis repositories", call: "POST /api/redis/r19/sessions?userId=u1" },
  { id: "R20", group: "redis", title: "SCAN thay vì KEYS, UNLINK", titleEn: "SCAN instead of KEYS, UNLINK", call: "GET /api/redis/r20/keys?pattern=lab:*" },
  { id: "C01", group: "combo", title: "Consumer idempotent", titleEn: "Idempotent consumer", call: "POST /api/combo/c01/events?times=3", observe: "combo.c01" },
  { id: "C02", group: "combo", title: "Huỷ cache theo sự kiện", titleEn: "Event-driven cache invalidation", call: "PUT /api/combo/c02/products/3/price?price=12345", observe: "combo.c02" },
  { id: "C03", group: "combo", title: "Phân tích thời gian thực", titleEn: "Real-time analytics", call: "POST /api/combo/c03/pageviews?count=1000", observe: "combo.c03" },
];
