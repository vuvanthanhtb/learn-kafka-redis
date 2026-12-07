/*
 * learn-kafka-redis
 * Copyright (c) 2026 Vũ Văn Thanh
 * Licensed under the MIT License. See LICENSE file in the project root.
 */
import Link from "next/link";
import type { Metadata } from "next";
import { labCases } from "@/lib/cases";
import { LAB_REPO, lessonOfCase } from "@/lib/course";
import { caseBadge } from "@/lib/theme";
import T from "@/components/T";

export const metadata: Metadata = { title: "Phòng lab / Lab" };

const groups = [
  { id: "kafka", vi: "Kafka · K01–K18", en: "Kafka · K01–K18", color: "text-orange-600 dark:text-orange-400" },
  { id: "redis", vi: "Redis · R01–R20", en: "Redis · R01–R20", color: "text-red-600 dark:text-red-400" },
  { id: "combo", vi: "Kafka + Redis · C01–C03", en: "Kafka + Redis · C01–C03", color: "text-violet-600 dark:text-violet-400" },
] as const;

const steps = [
  ["git clone https://github.com/vuvanthanhtb/kafka-redis-lab && cd kafka-redis-lab", "Lấy mã nguồn lab", "Get the lab source"],
  ["docker compose --profile ui up -d", "Kafka :9092, Redis :6380, Kafka UI :8081, RedisInsight :5540", "Kafka :9092, Redis :6380, Kafka UI :8081, RedisInsight :5540"],
  ["mvn spring-boot:run", "Ứng dụng lab ở http://localhost:8080 (cần JDK 21+)", "Lab app at http://localhost:8080 (JDK 21+)"],
  ["curl -X POST 'localhost:8080/api/kafka/k01/basic?message=hi'", "Kích hoạt một case", "Trigger a case"],
  ["curl 'localhost:8080/api/logs?channel=kafka.k01'", "Xem log phía consumer", "Read the consumer-side log"],
];

export default function LabPage() {
  return (
    <main className="mx-auto max-w-6xl px-4 py-12 sm:px-6">
      <h1 className="text-4xl font-extrabold text-slate-900 dark:text-white">
        <T vi="Phòng lab kafka-redis-lab" en="The kafka-redis-lab" />
      </h1>
      <p className="mt-3 max-w-3xl text-slate-600 dark:text-slate-400">
        <T
          vi={
            <>
              Ứng dụng Spring Boot 4.1 (Java 21) gom 41 tình huống thường gặp của Kafka và Redis. Mỗi tình huống là một class riêng, kích hoạt
              qua REST; kết quả phía consumer ghi vào nhật ký trong bộ nhớ. Mã nguồn:{" "}
              <a href={LAB_REPO} target="_blank" rel="noreferrer" className="font-semibold text-orange-600 underline">
                {LAB_REPO.replace("https://", "")}
              </a>
              . Ảnh bên dưới là kết quả thu được khi chạy từng case.
            </>
          }
          en={
            <>
              A Spring Boot 4.1 (Java 21) app bundling 41 common Kafka and Redis scenarios. Each scenario is its own class, triggered over REST;
              consumer-side results go to an in-memory log. Source:{" "}
              <a href={LAB_REPO} target="_blank" rel="noreferrer" className="font-semibold text-orange-600 underline">
                {LAB_REPO.replace("https://", "")}
              </a>
              . The images below are the results of running each case.
            </>
          }
        />
      </p>

      <section className="mt-8 rounded-2xl border border-slate-200 bg-white p-6 dark:border-slate-800 dark:bg-slate-900">
        <h2 className="text-lg font-bold text-slate-900 dark:text-white">
          <T vi="Chạy lab trong 5 bước" en="Run the lab in 5 steps" />
        </h2>
        <ol className="mt-4 space-y-3">
          {steps.map(([cmd, vi, en], i) => (
            <li key={cmd} className="flex gap-3">
              <span className="grid h-6 w-6 shrink-0 place-items-center rounded-full bg-orange-500 text-xs font-bold text-white">{i + 1}</span>
              <div className="min-w-0">
                <code className="block overflow-x-auto rounded-lg bg-slate-900 px-3 py-2 font-mono text-sm text-slate-100">{cmd}</code>
                <span className="text-sm text-slate-500">
                  <T vi={vi} en={en} />
                </span>
              </div>
            </li>
          ))}
        </ol>
        <p className="mt-4 text-sm text-slate-500">
          <T
            vi={
              <>
                Chi tiết (chạy app bằng Docker khi máy không có JDK 21, dọn dữ liệu, xử lý sự cố) xem bài{" "}
                <Link href="/learn/chuan-bi-lab/tong-quan-va-cai-dat" className="font-semibold text-orange-600 underline">
                  Tổng quan khóa học & dựng lab
                </Link>
                .
              </>
            }
            en={
              <>
                Details (running the app in Docker without a local JDK 21, cleanup, troubleshooting) are in{" "}
                <Link href="/learn/chuan-bi-lab/tong-quan-va-cai-dat" className="font-semibold text-orange-600 underline">
                  Course overview & lab setup
                </Link>
                .
              </>
            }
          />
        </p>
      </section>

      {groups.map((g) => (
        <section key={g.id} className="mt-14">
          <h2 className={`text-2xl font-bold ${g.color}`}>
            <T vi={g.vi} en={g.en} />
          </h2>
          <div className="mt-6 grid gap-5 md:grid-cols-2">
            {labCases
              .filter((c) => c.group === g.id)
              .map((c) => {
                const lesson = lessonOfCase(c.id);
                return (
                  <article
                    key={c.id}
                    id={c.id}
                    className="scroll-mt-24 overflow-hidden rounded-2xl border border-slate-200 bg-white target:ring-2 target:ring-orange-500 dark:border-slate-800 dark:bg-slate-900"
                  >
                    <a href={`/images/results/${c.id}.png`} target="_blank" rel="noreferrer" className="block bg-slate-900">
                      {/* eslint-disable-next-line @next/next/no-img-element */}
                      <img
                        src={`/images/results/${c.id}.png`}
                        alt={`Kết quả / Result ${c.id}`}
                        loading="lazy"
                        className="h-64 w-full object-cover object-top transition hover:opacity-90"
                      />
                    </a>
                    <div className="p-4">
                      <div className="flex items-center gap-2">
                        <span className={`rounded px-1.5 py-0.5 font-mono text-xs font-bold ${caseBadge(c.id)}`}>{c.id}</span>
                        <h3 className="font-semibold text-slate-900 dark:text-white">
                          <T vi={c.title} en={c.titleEn} />
                        </h3>
                      </div>
                      <code className="mt-2 block truncate font-mono text-xs text-slate-500">{c.call}</code>
                      {c.observe && (
                        <code className="block truncate font-mono text-xs text-slate-400">GET /api/logs?channel={c.observe}</code>
                      )}
                      {lesson && (
                        <Link href={lesson.href} className="mt-3 inline-block text-sm font-semibold text-orange-600 hover:underline dark:text-orange-400">
                          <T vi={`Bài học: ${lesson.title} →`} en={`Lesson: ${lesson.titleEn} →`} />
                        </Link>
                      )}
                    </div>
                  </article>
                );
              })}
          </div>
        </section>
      ))}
    </main>
  );
}
