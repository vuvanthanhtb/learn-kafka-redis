/*
 * learn-kafka-redis
 * Copyright (c) 2026 Vũ Văn Thanh
 * Licensed under the MIT License. See LICENSE file in the project root.
 */
import fs from "node:fs";
import path from "node:path";
import matter from "gray-matter";

export type LessonDoc = {
  objectives: string[];
  body: string;
};

export type LessonContent = {
  vi: LessonDoc;
  /** Bản tiếng Anh (tùy chọn): content/<module>/<lesson>.en.md */
  en: LessonDoc | null;
};

const CONTENT_DIR = path.join(process.cwd(), "content");

function load(file: string): LessonDoc | null {
  if (!fs.existsSync(file)) return null;
  const { data, content } = matter(fs.readFileSync(file, "utf8"));
  return {
    objectives: Array.isArray(data.objectives) ? data.objectives.map(String) : [],
    body: content,
  };
}

export function getLessonContent(moduleSlug: string, lessonSlug: string): LessonContent | null {
  const base = path.join(CONTENT_DIR, moduleSlug, lessonSlug);
  const vi = load(`${base}.md`);
  if (!vi) return null;
  return { vi, en: load(`${base}.en.md`) };
}
