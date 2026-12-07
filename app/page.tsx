/*
 * learn-kafka-redis
 * Copyright (c) 2026 Vũ Văn Thanh
 * Licensed under the MIT License. See LICENSE file in the project root.
 */
import Link from "next/link";
import { flatLessons, levels, totalMinutes } from "@/lib/course";
import { labCases } from "@/lib/cases";
import { levelStyle } from "@/lib/theme";
import T from "@/components/T";
import { ContinueButton, ProgressBar } from "@/components/ProgressWidgets";

const features = [
  {
    icon: "🧪",
    vi: ["Học bằng phòng lab", "41 tình huống Kafka/Redis trong một ứng dụng Spring Boot, kích hoạt bằng một lệnh curl."],
    en: ["Learn by lab", "41 Kafka/Redis cases in one Spring Boot app, each triggered by a single curl."],
  },
  {
    icon: "🖼️",
    vi: ["Hình ảnh kết quả chi tiết", "Mỗi case có ảnh request – response – log consumer, kèm ảnh Kafka UI và RedisInsight."],
    en: ["Detailed result images", "Every case has request – response – consumer-log images, plus Kafka UI and RedisInsight screenshots."],
  },
  {
    icon: "🧭",
    vi: ["Sơ đồ & giải thích", "Sơ đồ luồng dữ liệu cho từng khái niệm, phân tích vì sao kết quả lại như vậy."],
    en: ["Diagrams & explanations", "Data-flow diagrams for each concept, with analysis of why the results look the way they do."],
  },
  {
    icon: "✅",
    vi: ["Bài tập & quiz", "Bài tập tự làm trên lab và câu hỏi trắc nghiệm cuối mỗi bài; tiến độ lưu trên máy bạn."],
    en: ["Exercises & quizzes", "Hands-on exercises and a quiz in every lesson; progress is saved on your device."],
  },
];

export default function Home() {
  const hrefs = flatLessons.map((l) => l.href);
  return (
    <main>
      {/* Hero */}
      <section className="relative overflow-hidden border-b border-slate-200 dark:border-slate-800">
        <div className="pointer-events-none absolute inset-0 bg-[radial-gradient(ellipse_at_top,rgba(99,102,241,0.18),transparent_60%)]" />
        <div className="relative mx-auto max-w-7xl px-4 py-20 sm:px-6 lg:py-28">
          <p className="mb-4 inline-flex items-center gap-2 rounded-full border border-orange-200 bg-white/70 px-3 py-1 text-xs font-semibold text-orange-700 dark:border-orange-900 dark:bg-orange-950/50 dark:text-orange-300">
            learn-kafka-redis · kafka-redis-lab
          </p>
          <h1 className="max-w-4xl text-4xl font-extrabold tracking-tight text-slate-900 sm:text-6xl dark:text-white">
            <T
              vi={
                <>
                  <span className="bg-gradient-to-r from-orange-500 to-red-600 bg-clip-text text-transparent">Kafka & Redis</span> qua phòng lab thực hành
                </>
              }
              en={
                <>
                  <span className="bg-gradient-to-r from-orange-500 to-red-600 bg-clip-text text-transparent">Kafka & Redis</span> through a hands-on lab
                </>
              }
            />
          </h1>
          <p className="mt-6 max-w-2xl text-lg text-slate-600 dark:text-slate-400">
            <T
              vi="Từ topic, partition, consumer group, kiểu dữ liệu Redis → retry, Dead Letter Topic, transaction, cache → Kafka Streams, khoá phân tán, rate limit, Lua → kết hợp Kafka + Redis trong hệ thống thật. Mọi kết quả đều minh họa bằng hình ảnh từ lab."
              en="From topics, partitions, consumer groups and Redis data types → retries, dead letter topics, transactions, caching → Kafka Streams, distributed locks, rate limiting, Lua → Kafka + Redis together in real systems. Every result is illustrated with images from the lab."
            />
          </p>
          <div className="mt-8 flex flex-wrap items-center gap-4">
            <ContinueButton lessons={flatLessons.map((l) => ({ href: l.href }))} />
            <Link href="/learn" className="rounded-xl border border-slate-300 px-6 py-3 font-semibold transition hover:bg-white dark:border-slate-700 dark:hover:bg-slate-900">
              <T vi="Xem lộ trình" en="View roadmap" />
            </Link>
          </div>
          <dl className="mt-12 grid max-w-3xl grid-cols-2 gap-6 sm:grid-cols-4">
            {[
              [levels.length, "Cấp độ", "Levels"],
              [flatLessons.length, "Bài học", "Lessons"],
              [labCases.length, "Tình huống lab", "Lab cases"],
              [`~${Math.round(totalMinutes / 60)}h`, "Thời lượng", "Duration"],
            ].map(([v, vi, en]) => (
              <div key={String(vi)}>
                <dt className="text-sm text-slate-500">
                  <T vi={vi} en={en} />
                </dt>
                <dd className="text-3xl font-bold text-slate-900 dark:text-white">{v}</dd>
              </div>
            ))}
          </dl>
          <div className="mt-8 max-w-md">
            <ProgressBar hrefs={hrefs} />
          </div>
        </div>
      </section>

      {/* Levels */}
      <section className="mx-auto max-w-7xl px-4 py-16 sm:px-6">
        <h2 className="text-3xl font-bold text-slate-900 dark:text-white">
          <T vi="Lộ trình học" en="Learning path" />
        </h2>
        <div className="mt-8 grid gap-6 md:grid-cols-2">
          {levels.map((lv, i) => {
            const st = levelStyle[lv.color];
            return (
              <div key={lv.id} className={`relative overflow-hidden rounded-2xl border bg-white p-6 dark:bg-slate-900 ${st.ring}`}>
                <div className={`absolute inset-x-0 top-0 h-1 bg-gradient-to-r ${st.grad}`} />
                <div className="flex items-center gap-3">
                  <span className={`rounded-full px-3 py-1 text-xs font-bold ${st.badge}`}>
                    <T vi={`Cấp độ ${i + 1}`} en={`Level ${i + 1}`} />
                  </span>
                </div>
                <h3 className="mt-3 text-2xl font-bold text-slate-900 dark:text-white">
                  <T vi={lv.name} en={lv.nameEn} />
                </h3>
                <p className="text-slate-500">
                  <T vi={lv.tagline} en={lv.taglineEn} />
                </p>
                <ul className="mt-5 space-y-3">
                  {lv.modules.map((m) => (
                    <li key={m.slug}>
                      <Link href={`/learn/${m.slug}/${m.lessons[0].slug}`} className="group flex gap-3 rounded-xl p-2 transition hover:bg-slate-50 dark:hover:bg-slate-800/60">
                        <span className={`mt-0.5 font-mono text-xs font-bold ${st.text}`}>{m.code}</span>
                        <span>
                          <span className="font-semibold text-slate-900 group-hover:text-orange-600 dark:text-slate-100">
                            <T vi={m.title} en={m.titleEn} />
                          </span>
                          <span className="block text-sm text-slate-500">
                            {m.lessons.length} <T vi="bài" en="lessons" /> · <T vi={m.summary} en={m.summaryEn} />
                          </span>
                        </span>
                      </Link>
                    </li>
                  ))}
                </ul>
              </div>
            );
          })}
        </div>
      </section>

      {/* Features */}
      <section className="mx-auto max-w-7xl px-4 sm:px-6">
        <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
          {features.map((f) => (
            <div key={f.icon} className="rounded-2xl border border-slate-200 bg-white p-5 dark:border-slate-800 dark:bg-slate-900">
              <div className="text-2xl">{f.icon}</div>
              <h3 className="mt-2 font-semibold text-slate-900 dark:text-white">
                <T vi={f.vi[0]} en={f.en[0]} />
              </h3>
              <p className="mt-1 text-sm text-slate-500">
                <T vi={f.vi[1]} en={f.en[1]} />
              </p>
            </div>
          ))}
        </div>
      </section>

      {/* Lab teaser */}
      <section className="mx-auto max-w-7xl px-4 pt-16 sm:px-6">
        <div className="flex items-end justify-between">
          <h2 className="text-3xl font-bold text-slate-900 dark:text-white">
            <T vi="Kết quả lab tiêu biểu" en="Featured lab results" />
          </h2>
          <Link href="/lab" className="text-sm font-semibold text-orange-600 hover:underline dark:text-orange-400">
            <T vi="Xem cả 41 case →" en="See all 41 cases →" />
          </Link>
        </div>
        <div className="mt-6 grid gap-5 md:grid-cols-3">
          {[
            ["K08", "/images/ui/ku-retry-dlt.png", "Dead Letter Topic trên Kafka UI", "Dead letter topic in Kafka UI"],
            ["R17", "/images/results/R17.png", "Flash sale: Lua chống bán vượt", "Flash sale: Lua prevents overselling"],
            ["R14", "/images/ui/ri-stream-groups.png", "Redis Streams trên RedisInsight", "Redis Streams in RedisInsight"],
          ].map(([id, img, vi, en]) => (
            <Link
              key={id}
              href={`/lab#${id}`}
              className="group overflow-hidden rounded-2xl border border-slate-200 bg-white transition hover:-translate-y-0.5 hover:shadow-lg dark:border-slate-800 dark:bg-slate-900"
            >
              {/* eslint-disable-next-line @next/next/no-img-element */}
              <img src={img} alt={vi} className="h-56 w-full object-cover object-top" loading="lazy" />
              <div className="p-4">
                <span className="font-mono text-xs font-bold text-orange-600">{id}</span>
                <div className="font-semibold group-hover:text-orange-600">
                  <T vi={vi} en={en} />
                </div>
              </div>
            </Link>
          ))}
        </div>
      </section>
    </main>
  );
}
