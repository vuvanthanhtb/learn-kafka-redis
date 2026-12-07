/*
 * learn-kafka-redis
 * Copyright (c) 2026 Vũ Văn Thanh
 * Licensed under the MIT License. See LICENSE file in the project root.
 */
"use client";

import { setLang, useLang } from "./lang";

export default function LangToggle() {
  const lang = useLang();
  return (
    <div className="flex rounded-lg border border-slate-200 p-0.5 text-xs font-bold dark:border-slate-700" role="group" aria-label="Language">
      {(["vi", "en"] as const).map((l) => (
        <button
          key={l}
          type="button"
          onClick={() => setLang(l)}
          aria-pressed={lang === l}
          className={`rounded-md px-2 py-1 uppercase transition ${
            lang === l ? "bg-orange-600 text-white" : "text-slate-500 hover:text-slate-900 dark:hover:text-white"
          }`}
        >
          {l}
        </button>
      ))}
    </div>
  );
}
