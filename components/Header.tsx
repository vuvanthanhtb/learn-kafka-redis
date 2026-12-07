/*
 * learn-kafka-redis
 * Copyright (c) 2026 Vũ Văn Thanh
 * Licensed under the MIT License. See LICENSE file in the project root.
 */
import Link from "next/link";
import ThemeToggle from "./ThemeToggle";
import LangToggle from "./LangToggle";
import T from "./T";

const nav = [
  { href: "/learn", vi: "Lộ trình", en: "Roadmap" },
  { href: "/lab", vi: "Phòng lab", en: "Lab" },
];

export default function Header() {
  return (
    <header className="sticky top-0 z-40 border-b border-slate-200/80 bg-white/80 backdrop-blur dark:border-slate-800 dark:bg-slate-950/80">
      <div className="mx-auto flex h-16 max-w-7xl items-center gap-3 px-4 sm:gap-6 sm:px-6">
        <Link href="/" className="flex items-center gap-2.5 font-bold text-slate-900 dark:text-white">
          <span className="grid h-8 w-8 place-items-center rounded-lg bg-gradient-to-br from-orange-500 to-red-600 text-[11px] font-black text-white shadow">
            K·R
          </span>
          <span className="hidden text-lg tracking-tight sm:inline">
            learn<span className="text-orange-600 dark:text-orange-400">-kafka</span>
            <span className="text-red-600 dark:text-red-400">-redis</span>
          </span>
        </Link>
        <nav className="flex items-center gap-1 text-sm font-medium">
          {nav.map((n) => (
            <Link
              key={n.href}
              href={n.href}
              className="rounded-lg px-2.5 py-2 text-slate-600 transition hover:bg-slate-100 hover:text-slate-900 sm:px-3 dark:text-slate-400 dark:hover:bg-slate-800 dark:hover:text-white"
            >
              <T vi={n.vi} en={n.en} />
            </Link>
          ))}
        </nav>
        <div className="ml-auto flex items-center gap-2">
          <LangToggle />
          <ThemeToggle />
        </div>
      </div>
    </header>
  );
}
