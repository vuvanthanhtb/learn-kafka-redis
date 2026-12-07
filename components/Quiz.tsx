/*
 * learn-kafka-redis
 * Copyright (c) 2026 Vũ Văn Thanh
 * Licensed under the MIT License. See LICENSE file in the project root.
 */
"use client";

import { useState } from "react";
import T from "./T";

export type QuizQuestion = {
  q: string;
  options: string[];
  answer: number;
  explain?: string;
};

export default function Quiz({ questions }: { questions: QuizQuestion[] }) {
  const [picked, setPicked] = useState<(number | null)[]>(() => questions.map(() => null));
  const [submitted, setSubmitted] = useState(false);

  const score = picked.reduce<number>((s, p, i) => s + (p === questions[i].answer ? 1 : 0), 0);
  const allAnswered = picked.every((p) => p !== null);

  return (
    <div className="not-prose my-8 rounded-2xl border border-orange-200 bg-orange-50/60 p-5 sm:p-6 dark:border-orange-900 dark:bg-orange-950/30">
      <div className="mb-4 flex items-center gap-2">
        <span className="grid h-8 w-8 place-items-center rounded-lg bg-orange-600 text-white">?</span>
        <h3 className="!m-0 text-lg font-bold text-slate-900 dark:text-white"><T vi="Kiểm tra nhanh" en="Quick check" /></h3>
        {submitted && (
          <span
            className={`ml-auto rounded-full px-3 py-1 text-sm font-semibold ${
              score === questions.length
                ? "bg-emerald-100 text-emerald-700 dark:bg-emerald-900/50 dark:text-emerald-300"
                : "bg-amber-100 text-amber-700 dark:bg-amber-900/50 dark:text-amber-300"
            }`}
          >
            {score}/{questions.length} <T vi="đúng" en="correct" />
          </span>
        )}
      </div>
      <ol className="!my-0 !list-none space-y-6 !pl-0">
        {questions.map((q, qi) => (
          <li key={qi}>
            <p className="!mt-0 !mb-2 font-medium text-slate-900 dark:text-slate-100">
              {qi + 1}. {q.q}
            </p>
            <div className="grid gap-2">
              {q.options.map((opt, oi) => {
                const chosen = picked[qi] === oi;
                const correct = q.answer === oi;
                let style =
                  "border-slate-200 bg-white hover:border-orange-400 dark:border-slate-700 dark:bg-slate-900 dark:hover:border-orange-500";
                if (chosen && !submitted) style = "border-orange-500 bg-orange-100 dark:bg-orange-900/40";
                if (submitted && correct)
                  style = "border-emerald-500 bg-emerald-50 dark:border-emerald-600 dark:bg-emerald-950/50";
                if (submitted && chosen && !correct)
                  style = "border-rose-500 bg-rose-50 dark:border-rose-600 dark:bg-rose-950/40";
                return (
                  <button
                    key={oi}
                    type="button"
                    disabled={submitted}
                    onClick={() => setPicked((p) => p.map((v, i) => (i === qi ? oi : v)))}
                    className={`flex items-start gap-3 rounded-xl border px-4 py-2.5 text-left text-sm transition ${style}`}
                  >
                    <span className="mt-0.5 font-mono text-xs font-bold text-slate-400">
                      {String.fromCharCode(65 + oi)}
                    </span>
                    <span className="font-mono text-[0.9em] whitespace-pre-wrap">{opt}</span>
                  </button>
                );
              })}
            </div>
            {submitted && q.explain && (
              <p className="!mt-2 !mb-0 rounded-lg bg-white/70 px-3 py-2 text-sm text-slate-600 dark:bg-slate-900/60 dark:text-slate-400">
                💡 {q.explain}
              </p>
            )}
          </li>
        ))}
      </ol>
      <div className="mt-6 flex gap-3">
        {!submitted ? (
          <button
            type="button"
            disabled={!allAnswered}
            onClick={() => setSubmitted(true)}
            className="rounded-xl bg-orange-600 px-5 py-2 text-sm font-semibold text-white shadow transition hover:bg-orange-500 disabled:cursor-not-allowed disabled:opacity-40"
          >
            <T vi="Nộp bài" en="Submit" />
          </button>
        ) : (
          <button
            type="button"
            onClick={() => {
              setSubmitted(false);
              setPicked(questions.map(() => null));
            }}
            className="rounded-xl border border-slate-300 px-5 py-2 text-sm font-semibold transition hover:bg-white dark:border-slate-700 dark:hover:bg-slate-900"
          >
            <T vi="Làm lại" en="Try again" />
          </button>
        )}
      </div>
    </div>
  );
}
