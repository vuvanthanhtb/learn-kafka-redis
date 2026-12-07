/*
 * learn-kafka-redis
 * Copyright (c) 2026 Vũ Văn Thanh
 * Licensed under the MIT License. See LICENSE file in the project root.
 */
import Link from "next/link";
import type { Metadata } from "next";
import { flatLessons, levels } from "@/lib/course";
import { caseBadge, levelStyle } from "@/lib/theme";
import T from "@/components/T";
import { LessonCheck, ProgressBar, ResetProgress } from "@/components/ProgressWidgets";

export const metadata: Metadata = { title: "Lộ trình / Roadmap" };

export default function LearnPage() {
  return (
    <main className="mx-auto max-w-5xl px-4 py-12 sm:px-6">
      <h1 className="text-4xl font-extrabold text-slate-900 dark:text-white">
        <T vi="Lộ trình khóa học" en="Course roadmap" />
      </h1>
      <p className="mt-3 max-w-2xl text-slate-600 dark:text-slate-400">
        <T
          vi="Học tuần tự từ trên xuống. Mỗi bài gắn với một hoặc vài tình huống (case) trong phòng lab kafka-redis-lab: đọc lý thuyết, chạy lệnh, rồi đối chiếu với hình ảnh kết quả."
          en="Go from top to bottom. Each lesson maps to one or more cases of the kafka-redis-lab: read the theory, run the commands, then compare with the result images."
        />
      </p>
      <div className="mt-6 flex items-end gap-6">
        <div className="flex-1">
          <ProgressBar hrefs={flatLessons.map((l) => l.href)} />
        </div>
        <ResetProgress />
      </div>

      <ol className="relative mt-12 space-y-14 border-l-2 border-slate-200 pl-8 dark:border-slate-800">
        {levels.map((lv, li) => {
          const st = levelStyle[lv.color];
          return (
            <li key={lv.id} className="relative">
              <span className={`absolute top-1 -left-[43px] grid h-6 w-6 place-items-center rounded-full text-xs font-bold text-white ${st.dot}`}>{li + 1}</span>
              <div className="flex flex-wrap items-baseline gap-3">
                <h2 className="text-2xl font-bold text-slate-900 dark:text-white">
                  <T vi={lv.name} en={lv.nameEn} />
                </h2>
                <span className="text-slate-500">
                  <T vi={lv.tagline} en={lv.taglineEn} />
                </span>
              </div>
              <div className="mt-5 space-y-5">
                {lv.modules.map((m) => (
                  <section key={m.slug} className={`rounded-2xl border bg-white p-5 dark:bg-slate-900 ${st.ring}`}>
                    <div className="flex items-center gap-3">
                      <span className={`rounded-md px-2 py-0.5 font-mono text-xs font-bold ${st.badge}`}>{m.code}</span>
                      <h3 className="text-lg font-semibold text-slate-900 dark:text-white">
                        <T vi={m.title} en={m.titleEn} />
                      </h3>
                    </div>
                    <p className="mt-2 text-sm text-slate-500">
                      <T vi={m.summary} en={m.summaryEn} />
                    </p>
                    <ul className="mt-4 divide-y divide-slate-100 dark:divide-slate-800">
                      {m.lessons.map((l, i) => (
                        <li key={l.slug}>
                          <Link href={`/learn/${m.slug}/${l.slug}`} className="group flex items-center gap-3 py-2.5">
                            <LessonCheck href={`/learn/${m.slug}/${l.slug}`} />
                            <span className="w-6 font-mono text-xs text-slate-400">{i + 1}.</span>
                            <span className="flex-1 font-medium group-hover:text-orange-600 dark:group-hover:text-orange-400">
                              <T vi={l.title} en={l.titleEn} />
                            </span>
                            <span className="hidden gap-1 sm:flex">
                              {l.cases.map((c) => (
                                <span key={c} className={`rounded px-1.5 py-0.5 font-mono text-[10px] font-bold ${caseBadge(c)}`}>
                                  {c}
                                </span>
                              ))}
                            </span>
                            <span className="text-xs text-slate-400">{l.minutes}′</span>
                          </Link>
                        </li>
                      ))}
                    </ul>
                  </section>
                ))}
              </div>
            </li>
          );
        })}
      </ol>
    </main>
  );
}
