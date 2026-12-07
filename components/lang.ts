/*
 * learn-kafka-redis
 * Copyright (c) 2026 Vũ Văn Thanh
 * Licensed under the MIT License. See LICENSE file in the project root.
 */
"use client";

import { useSyncExternalStore } from "react";

export type Lang = "vi" | "en";

function subscribe(cb: () => void) {
  const obs = new MutationObserver(cb);
  obs.observe(document.documentElement, { attributes: true, attributeFilter: ["data-lang"] });
  return () => obs.disconnect();
}

/** Ngôn ngữ hiện tại (dùng cho chuỗi trong thuộc tính / SVG). Current UI language. */
export function useLang(): Lang {
  return useSyncExternalStore(
    subscribe,
    () => (document.documentElement.dataset.lang === "en" ? "en" : "vi"),
    () => "vi",
  );
}

export function setLang(lang: Lang) {
  document.documentElement.dataset.lang = lang;
  document.documentElement.lang = lang;
  localStorage.setItem("lang", lang);
}
