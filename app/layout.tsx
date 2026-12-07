/*
 * learn-kafka-redis
 * Copyright (c) 2026 Vũ Văn Thanh
 * Licensed under the MIT License. See LICENSE file in the project root.
 */
import type { Metadata } from "next";
import "./globals.css";
import Header from "@/components/Header";
import T from "@/components/T";

export const metadata: Metadata = {
  title: {
    default: "Learn Kafka & Redis — học qua phòng lab thực hành / a hands-on lab course",
    template: "%s · Learn Kafka & Redis",
  },
  description:
    "Learn Kafka & Redis: khóa học Kafka và Redis thực hành trên phòng lab kafka-redis-lab (Spring Boot 4, Kafka 4.1 KRaft, Redis 7.4). 41 tình huống có hình ảnh kết quả chi tiết. A hands-on Kafka & Redis course.",
};

const bootScript = `try{var t=localStorage.getItem('theme');if(t==='dark'||(!t&&matchMedia('(prefers-color-scheme: dark)').matches))document.documentElement.classList.add('dark');var l=localStorage.getItem('lang');if(l==='en'){document.documentElement.dataset.lang='en';document.documentElement.lang='en'}}catch(e){}`;

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="vi" data-lang="vi" data-scroll-behavior="smooth" suppressHydrationWarning>
      <head>
        <script dangerouslySetInnerHTML={{ __html: bootScript }} />
      </head>
      <body className="min-h-screen">
        <Header />
        {children}
        <footer className="mt-24 border-t border-slate-200 py-10 text-center text-sm text-slate-500 dark:border-slate-800">
          <T
            vi="Learn Kafka & Redis · Thực hành trên kafka-redis-lab · Xây dựng với Next.js"
            en="Learn Kafka & Redis · Hands-on with kafka-redis-lab · Built with Next.js"
          />
          <p className="mt-2 text-xs">© 2026 Vũ Văn Thanh · MIT License</p>
        </footer>
      </body>
    </html>
  );
}
