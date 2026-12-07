/*
 * learn-kafka-redis
 * Copyright (c) 2026 Vũ Văn Thanh
 * Licensed under the MIT License. See LICENSE file in the project root.
 */
import Link from "next/link";
import { notFound } from "next/navigation";
import type { Metadata } from "next";
import { findLesson, flatLessons, levels } from "@/lib/course";
import { getLessonContent } from "@/lib/content";
import { extractToc } from "@/lib/slug";
import { caseBadge, levelStyle } from "@/lib/theme";
import Markdown from "@/components/Markdown";
import T from "@/components/T";
import { CompleteButton, LessonCheck, ProgressBar } from "@/components/ProgressWidgets";

type Params = { module: string; lesson: string };

export function generateStaticParams(): Params[] {
  return flatLessons.map((l) => ({ module: l.module.slug, lesson: l.slug }));
}

export async function generateMetadata({ params }: { params: Promise<Params> }): Promise<Metadata> {
  const { module, lesson } = await params;
  const l = findLesson(module, lesson);
  return { title: l ? `${l.title} / ${l.titleEn}` : "Not found" };
}

function Objectives({ items, en }: { items: string[]; en?: boolean }) {
  if (!items.length) return null;
  return (
    <div className="my-8 rounded-2xl border border-emerald-200 bg-emerald-50/70 p-5 dark:border-emerald-900 dark:bg-emerald-950/20">
      <h2 className="mb-2 text-sm font-bold tracking-wider text-emerald-700 uppercase dark:text-emerald-400">
        {en ? "Learning objectives" : "Mục tiêu bài học"}
      </h2>
      <ul className="space-y-1.5">
        {items.map((o) => (
          <li key={o} className="flex gap-2 text-[0.95rem]">
            <span className="text-emerald-600">✔</span>
            <span>{o}</span>
          </li>
        ))}
      </ul>
    </div>
  );
}

export default async function LessonPage({ params }: { params: Promise<Params> }) {
  const { module, lesson } = await params;
  const l = findLesson(module, lesson);
  if (!l) notFound();
  const content = getLessonContent(module, lesson);
  const prev = flatLessons[l.index - 1];
  const next = flatLessons[l.index + 1];
  const st = levelStyle[l.level.color];
  const tocVi = content ? extractToc(content.vi.body) : [];
  const tocEn = content?.en ? extractToc(content.en.body) : tocVi;

  return (
    <div className="mx-auto flex max-w-[90rem] gap-8 px-4 sm:px-6">
      {/* Sidebar */}
      <aside className="sticky top-16 hidden h-[calc(100vh-4rem)] w-72 shrink-0 overflow-y-auto border-r border-slate-200 py-8 pr-4 lg:block dark:border-slate-800">
        <ProgressBar hrefs={flatLessons.map((x) => x.href)} />
        <nav className="mt-6 space-y-6 text-sm">
          {levels.map((lv) => (
            <div key={lv.id}>
              <div className={`mb-2 text-xs font-bold tracking-wider uppercase ${levelStyle[lv.color].text}`}>
                <T vi={lv.name} en={lv.nameEn} />
              </div>
              {lv.modules.map((m) => (
                <details key={m.slug} open={m.slug === module} className="group mb-1">
                  <summary className="flex cursor-pointer list-none items-center gap-2 rounded-lg px-2 py-1.5 font-medium text-slate-700 hover:bg-slate-100 dark:text-slate-300 dark:hover:bg-slate-800">
                    <span className="font-mono text-[10px] text-slate-400">{m.code}</span>
                    <span className="flex-1 leading-snug">
                      <T vi={m.title} en={m.titleEn} />
                    </span>
                    <span className="text-slate-400 transition group-open:rotate-90">›</span>
                  </summary>
                  <ul className="mt-1 mb-2 ml-3 space-y-0.5 border-l border-slate-200 pl-2 dark:border-slate-800">
                    {m.lessons.map((x) => {
                      const href = `/learn/${m.slug}/${x.slug}`;
                      const active = m.slug === module && x.slug === lesson;
                      return (
                        <li key={x.slug}>
                          <Link
                            href={href}
                            className={`flex items-start gap-2 rounded-md px-2 py-1.5 leading-snug transition ${
                              active
                                ? "bg-orange-50 font-semibold text-orange-700 dark:bg-orange-950/60 dark:text-orange-300"
                                : "text-slate-600 hover:text-slate-900 dark:text-slate-400 dark:hover:text-white"
                            }`}
                          >
                            <span className="mt-px scale-75">
                              <LessonCheck href={href} />
                            </span>
                            <span>
                              <T vi={x.title} en={x.titleEn} />
                            </span>
                          </Link>
                        </li>
                      );
                    })}
                  </ul>
                </details>
              ))}
            </div>
          ))}
        </nav>
      </aside>

      {/* Main */}
      <main className="min-w-0 flex-1 py-10">
        <div className="mx-auto max-w-3xl">
          <nav className="flex flex-wrap items-center gap-2 text-xs text-slate-500">
            <Link href="/learn" className="hover:text-orange-600">
              <T vi="Lộ trình" en="Roadmap" />
            </Link>
            <span>/</span>
            <span className={`rounded px-1.5 py-0.5 font-semibold ${st.badge}`}>
              <T vi={l.level.name} en={l.level.nameEn} />
            </span>
            <span>/</span>
            <span>
              {l.module.code} · <T vi={l.module.title} en={l.module.titleEn} />
            </span>
          </nav>
          <h1 className="mt-4 text-3xl leading-tight font-extrabold text-slate-900 sm:text-4xl dark:text-white">
            <T vi={l.title} en={l.titleEn} />
          </h1>
          <div className="mt-3 flex flex-wrap items-center gap-4 text-sm text-slate-500">
            <span>
              ⏱ {l.minutes} <T vi="phút" en="min" />
            </span>
            {l.cases.length ? (
              <span className="flex flex-wrap items-center gap-1.5">
                🧪
                {l.cases.map((c) => (
                  <Link
                    key={c}
                    href={`/lab#${c}`}
                    className={`rounded px-1.5 py-0.5 font-mono text-[11px] font-bold ${caseBadge(c)}`}
                  >
                    {c}
                  </Link>
                ))}
              </span>
            ) : null}
            <span>
              <T vi={`Bài ${l.index + 1}/${flatLessons.length}`} en={`Lesson ${l.index + 1}/${flatLessons.length}`} />
            </span>
          </div>

          {!content ? (
            <p className="mt-10 rounded-xl bg-amber-50 p-6 text-amber-800 dark:bg-amber-950/30 dark:text-amber-300">
              <T vi="Nội dung bài học đang được biên soạn." en="This lesson is being written." />
            </p>
          ) : content.en ? (
            <>
              <div className="i18n-vi" lang="vi">
                <Objectives items={content.vi.objectives} />
                <Markdown source={content.vi.body} />
              </div>
              <div className="i18n-en" lang="en">
                <Objectives items={content.en.objectives} en />
                <Markdown source={content.en.body} />
              </div>
            </>
          ) : (
            <>
              <p className="i18n-en mt-6 rounded-xl border border-sky-200 bg-sky-50 px-4 py-3 text-sm text-sky-800 dark:border-sky-900 dark:bg-sky-950/30 dark:text-sky-300">
                🇻🇳 This lesson is currently written in Vietnamese. Technical terms are kept in English, and all demos and the interface are available in English.
              </p>
              <Objectives items={content.vi.objectives} />
              <Markdown source={content.vi.body} />
            </>
          )}

          <div className="mt-10 border-t border-slate-200 pt-6 dark:border-slate-800">
            <CompleteButton href={l.href} nextHref={next?.href} />
          </div>

          <div className="mt-8 grid gap-4 sm:grid-cols-2">
            {prev ? (
              <Link href={prev.href} className="rounded-xl border border-slate-200 p-4 transition hover:border-orange-400 dark:border-slate-800">
                <div className="text-xs text-slate-500">
                  ← <T vi="Bài trước" en="Previous" />
                </div>
                <div className="font-semibold">
                  <T vi={prev.title} en={prev.titleEn} />
                </div>
              </Link>
            ) : (
              <span />
            )}
            {next && (
              <Link href={next.href} className="rounded-xl border border-slate-200 p-4 text-right transition hover:border-orange-400 dark:border-slate-800">
                <div className="text-xs text-slate-500">
                  <T vi="Bài tiếp theo" en="Next" /> →
                </div>
                <div className="font-semibold">
                  <T vi={next.title} en={next.titleEn} />
                </div>
              </Link>
            )}
          </div>
        </div>
      </main>

      {/* TOC */}
      <aside className="sticky top-16 hidden h-[calc(100vh-4rem)] w-56 shrink-0 overflow-y-auto py-10 xl:block">
        {tocVi.length > 0 && (
          <>
            <div className="mb-3 text-xs font-bold tracking-wider text-slate-500 uppercase">
              <T vi="Trong bài này" en="On this page" />
            </div>
            {[
              { list: tocVi, cls: "i18n-vi" },
              { list: tocEn, cls: "i18n-en" },
            ].map(({ list, cls }) => (
              <ul key={cls} className={`${cls} space-y-2 text-sm`}>
                {list.map((t) => (
                  <li key={t.id}>
                    <a href={`#${t.id}`} className="text-slate-600 hover:text-orange-600 dark:text-slate-400 dark:hover:text-orange-400">
                      {t.text}
                    </a>
                  </li>
                ))}
              </ul>
            ))}
          </>
        )}
      </aside>
    </div>
  );
}
