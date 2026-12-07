/*
 * learn-kafka-redis
 * Copyright (c) 2026 Vũ Văn Thanh
 * Licensed under the MIT License. See LICENSE file in the project root.
 */
// Cấu trúc khóa học: Cấp độ → Module → Bài học.
// Mỗi bài học tương ứng một file markdown: content/<moduleSlug>/<lessonSlug>.md
// `cases` là mã các tình huống trong lab kafka-redis-lab (K01…K18, R01…R20, C01…C03) mà bài học sử dụng.

export type Lesson = {
  slug: string;
  title: string;
  titleEn: string;
  minutes: number;
  cases: string[];
};

export type Module = {
  slug: string;
  code: string;
  title: string;
  titleEn: string;
  summary: string;
  summaryEn: string;
  tech: "kafka" | "redis" | "combo" | "lab";
  lessons: Lesson[];
};

export type Level = {
  id: string;
  name: string;
  nameEn: string;
  tagline: string;
  taglineEn: string;
  color: "emerald" | "sky" | "violet" | "rose";
  modules: Module[];
};

export const LAB_REPO = "https://github.com/vuvanthanhtb/kafka-redis-lab";

export const levels: Level[] = [
  {
    id: "nen-tang",
    name: "Nền tảng",
    nameEn: "Foundations",
    tagline: "Dựng lab, khái niệm cốt lõi của Kafka và Redis",
    taglineEn: "Set up the lab, core concepts of Kafka and Redis",
    color: "emerald",
    modules: [
      {
        slug: "chuan-bi-lab",
        code: "M01",
        title: "Chuẩn bị phòng lab",
        titleEn: "Setting up the lab",
        summary: "Kiến trúc lab kafka-redis-lab, chạy Kafka 4.1 (KRaft) + Redis 7.4 bằng Docker, Spring Boot 4, Swagger UI, Kafka UI và RedisInsight.",
        summaryEn: "The kafka-redis-lab architecture: Kafka 4.1 (KRaft) + Redis 7.4 on Docker, Spring Boot 4, Swagger UI, Kafka UI and RedisInsight.",
        tech: "lab",
        lessons: [
          {
            slug: "tong-quan-va-cai-dat",
            title: "Tổng quan khóa học & dựng lab",
            titleEn: "Course overview & lab setup",
            minutes: 30,
            cases: [],
          },
        ],
      },
      {
        slug: "kafka-co-ban",
        code: "M02",
        title: "Kafka cơ bản",
        titleEn: "Kafka fundamentals",
        summary: "Broker, topic, partition, offset, producer và consumer group; key quyết định partition và thứ tự message.",
        summaryEn: "Brokers, topics, partitions, offsets, producers and consumer groups; how keys pick partitions and ordering.",
        tech: "kafka",
        lessons: [
          {
            slug: "kien-truc-kafka",
            title: "Kiến trúc Kafka & gửi/nhận message đầu tiên",
            titleEn: "Kafka architecture & your first message",
            minutes: 40,
            cases: ["K01"],
          },
          {
            slug: "key-partition-thu-tu",
            title: "Key, partition & thứ tự message",
            titleEn: "Keys, partitions & message ordering",
            minutes: 35,
            cases: ["K02", "K18"],
          },
          {
            slug: "producer-gui-va-header",
            title: "Producer: các kiểu gửi & header",
            titleEn: "Producers: send modes & headers",
            minutes: 35,
            cases: ["K03", "K04"],
          },
          {
            slug: "consumer-group-batch",
            title: "Consumer group & batch listener",
            titleEn: "Consumer groups & batch listeners",
            minutes: 35,
            cases: ["K05", "K06"],
          },
        ],
      },
      {
        slug: "redis-co-ban",
        code: "M03",
        title: "Redis cơ bản: kiểu dữ liệu",
        titleEn: "Redis fundamentals: data types",
        summary: "String, Hash, List, Set, Sorted Set và các cấu trúc đặc biệt HyperLogLog, Bitmap, Geo; quản lý key an toàn với SCAN/UNLINK.",
        summaryEn: "Strings, hashes, lists, sets, sorted sets and the special HyperLogLog, Bitmap and Geo types; safe key management with SCAN/UNLINK.",
        tech: "redis",
        lessons: [
          {
            slug: "redis-va-string",
            title: "Redis là gì? String, TTL & quản lý key",
            titleEn: "What is Redis? Strings, TTL & key management",
            minutes: 35,
            cases: ["R01", "R20"],
          },
          {
            slug: "hash-list-set",
            title: "Hash, List & Set",
            titleEn: "Hashes, lists & sets",
            minutes: 40,
            cases: ["R02", "R03", "R04"],
          },
          {
            slug: "sorted-set-leaderboard",
            title: "Sorted Set & bảng xếp hạng thời gian thực",
            titleEn: "Sorted sets & real-time leaderboards",
            minutes: 30,
            cases: ["R05"],
          },
          {
            slug: "hyperloglog-bitmap-geo",
            title: "HyperLogLog, Bitmap & Geo",
            titleEn: "HyperLogLog, bitmaps & geo",
            minutes: 40,
            cases: ["R06", "R07", "R08"],
          },
        ],
      },
    ],
  },
  {
    id: "trung-cap",
    name: "Trung cấp",
    nameEn: "Intermediate",
    tagline: "Kafka tin cậy và Redis làm cache",
    taglineEn: "Reliable Kafka and Redis as a cache",
    color: "sky",
    modules: [
      {
        slug: "kafka-tin-cay",
        code: "M04",
        title: "Kafka tin cậy: offset, retry, transaction",
        titleEn: "Reliable Kafka: offsets, retries, transactions",
        summary: "Commit offset thủ công, replay, retry chặn + Dead Letter Topic, retry topic không chặn, transaction và exactly-once.",
        summaryEn: "Manual offset commits, replay, blocking retry + dead letter topics, non-blocking retry topics, transactions and exactly-once.",
        tech: "kafka",
        lessons: [
          {
            slug: "commit-offset-va-replay",
            title: "Commit offset thủ công & đọc lại (replay)",
            titleEn: "Manual offset commits & replay",
            minutes: 35,
            cases: ["K07", "K14"],
          },
          {
            slug: "retry-va-dead-letter-topic",
            title: "Retry chặn, Dead Letter Topic & poison pill",
            titleEn: "Blocking retry, dead letter topics & poison pills",
            minutes: 40,
            cases: ["K08"],
          },
          {
            slug: "retry-topic-khong-chan",
            title: "Retry không chặn với retry topic",
            titleEn: "Non-blocking retry with retry topics",
            minutes: 35,
            cases: ["K09"],
          },
          {
            slug: "transaction-exactly-once",
            title: "Transaction & exactly-once",
            titleEn: "Transactions & exactly-once",
            minutes: 45,
            cases: ["K10"],
          },
        ],
      },
      {
        slug: "redis-cache",
        code: "M05",
        title: "Redis làm cache",
        titleEn: "Redis as a cache",
        summary: "Spring Cache (@Cacheable/@CachePut/@CacheEvict), cache-aside viết tay chống penetration – avalanche – stampede, Repository & keyspace event.",
        summaryEn: "Spring Cache (@Cacheable/@CachePut/@CacheEvict), hand-written cache-aside against penetration, avalanche and stampede, repositories & keyspace events.",
        tech: "redis",
        lessons: [
          {
            slug: "spring-cache",
            title: "Spring Cache trên Redis",
            titleEn: "Spring Cache on Redis",
            minutes: 35,
            cases: ["R09"],
          },
          {
            slug: "cache-aside-nang-cao",
            title: "Cache-aside: penetration, avalanche, stampede",
            titleEn: "Cache-aside: penetration, avalanche, stampede",
            minutes: 40,
            cases: ["R10"],
          },
          {
            slug: "repository-va-keyspace-event",
            title: "Redis Repository, session & sự kiện hết hạn",
            titleEn: "Redis repositories, sessions & expiry events",
            minutes: 35,
            cases: ["R19", "R18"],
          },
        ],
      },
    ],
  },
  {
    id: "nang-cao",
    name: "Nâng cao",
    nameEn: "Advanced",
    tagline: "Mẫu thiết kế, xử lý luồng và bài toán đồng thời",
    taglineEn: "Patterns, stream processing and concurrency",
    color: "violet",
    modules: [
      {
        slug: "kafka-nang-cao",
        code: "M06",
        title: "Kafka nâng cao",
        titleEn: "Advanced Kafka",
        summary: "Request/Reply, lọc message, nhiều kiểu message trên một topic, Kafka Streams, log compaction, quản trị topic và theo dõi lag.",
        summaryEn: "Request/reply, record filtering, multiple message types per topic, Kafka Streams, log compaction, topic admin and lag monitoring.",
        tech: "kafka",
        lessons: [
          {
            slug: "mau-giao-tiep",
            title: "Request/Reply, lọc & nhiều kiểu message",
            titleEn: "Request/reply, filtering & multiple message types",
            minutes: 40,
            cases: ["K11", "K12", "K13"],
          },
          {
            slug: "kafka-streams",
            title: "Kafka Streams: word count & Interactive Query",
            titleEn: "Kafka Streams: word count & interactive queries",
            minutes: 40,
            cases: ["K15"],
          },
          {
            slug: "compaction-va-quan-tri",
            title: "Log compaction, quản trị topic & consumer lag",
            titleEn: "Log compaction, topic admin & consumer lag",
            minutes: 40,
            cases: ["K17", "K16"],
          },
        ],
      },
      {
        slug: "redis-nang-cao",
        code: "M07",
        title: "Redis nâng cao: đồng thời & messaging",
        titleEn: "Advanced Redis: concurrency & messaging",
        summary: "Khoá phân tán, rate limiting (fixed/sliding/token bucket), MULTI/WATCH, pipeline, Lua script nguyên tử, Pub/Sub và Redis Streams.",
        summaryEn: "Distributed locks, rate limiting (fixed/sliding/token bucket), MULTI/WATCH, pipelining, atomic Lua scripts, Pub/Sub and Redis Streams.",
        tech: "redis",
        lessons: [
          {
            slug: "khoa-phan-tan",
            title: "Khoá phân tán với SET NX + Lua",
            titleEn: "Distributed locks with SET NX + Lua",
            minutes: 40,
            cases: ["R11"],
          },
          {
            slug: "rate-limiting",
            title: "Rate limiting: fixed window, sliding window, token bucket",
            titleEn: "Rate limiting: fixed window, sliding window, token bucket",
            minutes: 40,
            cases: ["R12"],
          },
          {
            slug: "transaction-pipeline-lua",
            title: "MULTI/WATCH, Pipeline & Lua script",
            titleEn: "MULTI/WATCH, pipelining & Lua scripts",
            minutes: 45,
            cases: ["R15", "R16", "R17"],
          },
          {
            slug: "pubsub-va-streams",
            title: "Pub/Sub vs Redis Streams",
            titleEn: "Pub/Sub vs Redis Streams",
            minutes: 40,
            cases: ["R13", "R14"],
          },
        ],
      },
    ],
  },
  {
    id: "thuc-chien",
    name: "Thực chiến",
    nameEn: "In production",
    tagline: "Kết hợp Kafka + Redis trong hệ thống thật",
    taglineEn: "Kafka + Redis together in real systems",
    color: "rose",
    modules: [
      {
        slug: "kafka-ket-hop-redis",
        code: "M08",
        title: "Kafka + Redis",
        titleEn: "Kafka + Redis",
        summary: "Consumer idempotent, huỷ cache theo sự kiện cho nhiều instance, phân tích thời gian thực và checklist đưa vào production.",
        summaryEn: "Idempotent consumers, event-driven cache invalidation across instances, real-time analytics and a production checklist.",
        tech: "combo",
        lessons: [
          {
            slug: "consumer-idempotent",
            title: "Consumer idempotent: chống xử lý trùng",
            titleEn: "Idempotent consumers: no double processing",
            minutes: 35,
            cases: ["C01"],
          },
          {
            slug: "huy-cache-theo-su-kien",
            title: "Huỷ cache theo sự kiện Kafka",
            titleEn: "Event-driven cache invalidation",
            minutes: 30,
            cases: ["C02"],
          },
          {
            slug: "phan-tich-thoi-gian-thuc",
            title: "Phân tích thời gian thực: Kafka → Redis",
            titleEn: "Real-time analytics: Kafka → Redis",
            minutes: 35,
            cases: ["C03"],
          },
          {
            slug: "tong-ket-production",
            title: "Tổng kết: chọn công cụ & checklist production",
            titleEn: "Wrap-up: choosing tools & production checklist",
            minutes: 30,
            cases: [],
          },
        ],
      },
    ],
  },
];

export type FlatLesson = Lesson & {
  module: Module;
  level: Level;
  index: number;
  href: string;
};

export const flatLessons: FlatLesson[] = (() => {
  const out: FlatLesson[] = [];
  for (const level of levels)
    for (const module of level.modules)
      for (const lesson of module.lessons)
        out.push({ ...lesson, module, level, index: out.length, href: `/learn/${module.slug}/${lesson.slug}` });
  return out;
})();

export const allModules = levels.flatMap((l) => l.modules.map((m) => ({ ...m, level: l })));

export function findLesson(moduleSlug: string, lessonSlug: string) {
  return flatLessons.find((l) => l.module.slug === moduleSlug && l.slug === lessonSlug);
}

/** Bài học dùng một case của lab (vd. "K08"). */
export function lessonOfCase(id: string) {
  return flatLessons.find((l) => l.cases.includes(id));
}

export const totalMinutes = flatLessons.reduce((s, l) => s + l.minutes, 0);
