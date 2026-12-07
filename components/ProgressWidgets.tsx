/*
 * learn-kafka-redis
 * Copyright (c) 2026 Vũ Văn Thanh
 * Licensed under the MIT License. See LICENSE file in the project root.
 */
"use client";

import Link from "next/link";
import { useProgress } from "./progress";
import T from "./T";

export function LessonCheck({ href }: { href: string }) {
  const { isDone } = useProgress();
  return isDone(href) ? (
    <span className="grid h-5 w-5 shrink-0 place-items-center rounded-full bg-emerald-500 text-[11px] text-white">✓</span>
  ) : (
    <span className="h-5 w-5 shrink-0 rounded-full border-2 border-slate-300 dark:border-slate-700" />
  );
}

export function ProgressBar({ hrefs, label = true }: { hrefs: string[]; label?: boolean }) {
  const { done } = useProgress();
  const n = hrefs.filter((h) => done.includes(h)).length;
  const pct = hrefs.length ? Math.round((n / hrefs.length) * 100) : 0;
  return (
    <div>
      {label && (
        <div className="mb-1.5 flex justify-between text-xs font-medium text-slate-500">
          <T vi={`Đã hoàn thành ${n}/${hrefs.length} bài`} en={`Completed ${n}/${hrefs.length} lessons`} />
          <span>{pct}%</span>
        </div>
      )}
      <div className="h-2 overflow-hidden rounded-full bg-slate-200 dark:bg-slate-800">
        <div className="h-full rounded-full bg-gradient-to-r from-orange-500 to-red-500 transition-all" style={{ width: `${pct}%` }} />
      </div>
    </div>
  );
}

export function ContinueButton({ lessons }: { lessons: { href: string }[] }) {
  const { done } = useProgress();
  const next = lessons.find((l) => !done.includes(l.href)) ?? lessons[0];
  const started = done.length > 0;
  return (
    <Link
      href={next.href}
      className="inline-flex items-center gap-2 rounded-xl bg-orange-600 px-6 py-3 font-semibold text-white shadow-lg shadow-orange-500/25 transition hover:bg-orange-500"
    >
      {started ? <T vi="Học tiếp" en="Continue learning" /> : <T vi="Bắt đầu học" en="Start learning" />}
      <span aria-hidden>→</span>
    </Link>
  );
}

export function CompleteButton({ href, nextHref }: { href: string; nextHref?: string }) {
  const { isDone, toggle } = useProgress();
  const done = isDone(href);
  return (
    <div className="flex flex-wrap items-center gap-3">
      <button
        type="button"
        onClick={() => toggle(href)}
        className={`rounded-xl px-5 py-2.5 text-sm font-semibold transition ${
          done
            ? "bg-emerald-100 text-emerald-700 hover:bg-emerald-200 dark:bg-emerald-900/40 dark:text-emerald-300"
            : "bg-emerald-600 text-white shadow hover:bg-emerald-500"
        }`}
      >
        {done ? <T vi="✓ Đã hoàn thành" en="✓ Completed" /> : <T vi="Đánh dấu hoàn thành" en="Mark as complete" />}
      </button>
      {nextHref && !done && (
        <Link
          href={nextHref}
          onClick={() => toggle(href, true)}
          className="text-sm font-semibold text-orange-600 hover:underline dark:text-orange-400"
        >
          <T vi="Hoàn thành & học bài tiếp →" en="Complete & go to next →" />
        </Link>
      )}
    </div>
  );
}

export function ResetProgress() {
  const { reset, done } = useProgress();
  if (!done.length) return null;
  return (
    <button type="button" onClick={() => confirm("Reset?") && reset()} className="text-xs text-slate-400 underline hover:text-rose-500">
      <T vi="Xóa tiến độ" en="Reset progress" />
    </button>
  );
}
