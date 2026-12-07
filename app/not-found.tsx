/*
 * learn-kafka-redis
 * Copyright (c) 2026 Vũ Văn Thanh
 * Licensed under the MIT License. See LICENSE file in the project root.
 */
import Link from "next/link";
import T from "@/components/T";

export default function NotFound() {
  return (
    <main className="mx-auto max-w-xl px-4 py-24 text-center">
      <p className="text-6xl font-black text-orange-500">404</p>
      <h1 className="mt-4 text-2xl font-bold">
        <T vi="Không tìm thấy trang" en="Page not found" />
      </h1>
      <Link href="/learn" className="mt-6 inline-block font-semibold text-orange-600 hover:underline">
        <T vi="← Về lộ trình" en="← Back to roadmap" />
      </Link>
    </main>
  );
}
