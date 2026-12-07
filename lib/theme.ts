/*
 * learn-kafka-redis
 * Copyright (c) 2026 Vũ Văn Thanh
 * Licensed under the MIT License. See LICENSE file in the project root.
 */
import type { Level } from "./course";

export const levelStyle: Record<Level["color"], { badge: string; ring: string; grad: string; text: string; dot: string }> = {
  emerald: {
    badge: "bg-emerald-100 text-emerald-700 dark:bg-emerald-900/40 dark:text-emerald-300",
    ring: "border-emerald-200 dark:border-emerald-900",
    grad: "from-emerald-500 to-teal-500",
    text: "text-emerald-600 dark:text-emerald-400",
    dot: "bg-emerald-500",
  },
  sky: {
    badge: "bg-sky-100 text-sky-700 dark:bg-sky-900/40 dark:text-sky-300",
    ring: "border-sky-200 dark:border-sky-900",
    grad: "from-sky-500 to-indigo-500",
    text: "text-sky-600 dark:text-sky-400",
    dot: "bg-sky-500",
  },
  violet: {
    badge: "bg-violet-100 text-violet-700 dark:bg-violet-900/40 dark:text-violet-300",
    ring: "border-violet-200 dark:border-violet-900",
    grad: "from-violet-500 to-fuchsia-500",
    text: "text-violet-600 dark:text-violet-400",
    dot: "bg-violet-500",
  },
  rose: {
    badge: "bg-rose-100 text-rose-700 dark:bg-rose-900/40 dark:text-rose-300",
    ring: "border-rose-200 dark:border-rose-900",
    grad: "from-rose-500 to-orange-500",
    text: "text-rose-600 dark:text-rose-400",
    dot: "bg-rose-500",
  },
};

/** Màu badge theo nhóm case: K = Kafka (cam), R = Redis (đỏ), C = Kafka + Redis (tím). */
export function caseBadge(id: string) {
  if (id.startsWith("K")) return "bg-orange-100 text-orange-700 dark:bg-orange-900/40 dark:text-orange-300";
  if (id.startsWith("R")) return "bg-red-100 text-red-700 dark:bg-red-900/40 dark:text-red-300";
  return "bg-violet-100 text-violet-700 dark:bg-violet-900/40 dark:text-violet-300";
}
