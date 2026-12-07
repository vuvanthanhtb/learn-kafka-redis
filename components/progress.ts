/*
 * learn-kafka-redis
 * Copyright (c) 2026 Vũ Văn Thanh
 * Licensed under the MIT License. See LICENSE file in the project root.
 */
"use client";

import { useCallback, useSyncExternalStore } from "react";

const KEY = "learn-kafka-redis-progress-v1";
const listeners = new Set<() => void>();
let cache: string | null = null;
const EMPTY: string[] = [];
let parsed: string[] = EMPTY;

function read(): string[] {
  if (typeof window === "undefined") return EMPTY;
  const raw = window.localStorage.getItem(KEY);
  if (raw !== cache) {
    cache = raw;
    try {
      parsed = raw ? (JSON.parse(raw) as string[]) : EMPTY;
    } catch {
      parsed = EMPTY;
    }
  }
  return parsed;
}

function write(list: string[]) {
  window.localStorage.setItem(KEY, JSON.stringify(list));
  listeners.forEach((l) => l());
}

function subscribe(cb: () => void) {
  listeners.add(cb);
  const onStorage = (e: StorageEvent) => e.key === KEY && cb();
  window.addEventListener("storage", onStorage);
  return () => {
    listeners.delete(cb);
    window.removeEventListener("storage", onStorage);
  };
}

export function useProgress() {
  const done = useSyncExternalStore(subscribe, read, () => EMPTY);
  const toggle = useCallback((href: string, value?: boolean) => {
    const cur = new Set(read());
    const next = value ?? !cur.has(href);
    if (next) cur.add(href);
    else cur.delete(href);
    write([...cur]);
  }, []);
  const reset = useCallback(() => write([]), []);
  return { done, isDone: (href: string) => done.includes(href), toggle, reset };
}
