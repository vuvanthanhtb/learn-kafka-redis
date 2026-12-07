/*
 * learn-kafka-redis
 * Copyright (c) 2026 Vũ Văn Thanh
 * Licensed under the MIT License. See LICENSE file in the project root.
 */
import type { ReactNode } from "react";

/**
 * Văn bản song ngữ. Cả hai bản được render; CSS ẩn bản không dùng dựa vào
 * thuộc tính <html data-lang>. Tiếng Việt là mặc định.
 * Bilingual text: both versions render, CSS hides the inactive one. Vietnamese is the default.
 */
export default function T({ vi, en, block = false }: { vi: ReactNode; en?: ReactNode; block?: boolean }) {
  const Tag = block ? "div" : "span";
  if (en === undefined) return <Tag>{vi}</Tag>;
  return (
    <>
      <Tag lang="vi" className="i18n-vi">
        {vi}
      </Tag>
      <Tag lang="en" className="i18n-en">
        {en}
      </Tag>
    </>
  );
}
