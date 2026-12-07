/*
 * learn-kafka-redis
 * Copyright (c) 2026 Vũ Văn Thanh
 * Licensed under the MIT License. See LICENSE file in the project root.
 */
import ReactMarkdown, { type Components } from "react-markdown";
import remarkGfm from "remark-gfm";
import rehypeHighlight from "rehype-highlight";
import type { Element, ElementContent } from "hast";
import Quiz, { type QuizQuestion } from "./Quiz";
import { slugify } from "@/lib/slug";

function hastText(node: ElementContent | Element): string {
  if (node.type === "text") return node.value;
  if (node.type === "element") return node.children.map(hastText).join("");
  return "";
}

function childText(children: React.ReactNode): string {
  if (typeof children === "string" || typeof children === "number") return String(children);
  if (Array.isArray(children)) return children.map(childText).join("");
  if (children && typeof children === "object" && "props" in children)
    return childText((children as { props: { children?: React.ReactNode } }).props.children);
  return "";
}

/** Đoạn văn chỉ chứa ảnh → render thành <figure> (không bọc trong <p>). */
function isImageOnly(node: Element | undefined) {
  if (!node) return false;
  const kids = node.children.filter((c) => !(c.type === "text" && c.value.trim() === ""));
  return kids.length > 0 && kids.every((c) => c.type === "element" && c.tagName === "img");
}

const KIND = {
  vi: { result: "Kết quả lab", ui: "Ảnh giao diện", diagram: "Sơ đồ", open: "Mở ảnh kích thước đầy đủ", quizErr: "Lỗi JSON quiz" },
  en: { result: "Lab result", ui: "Screenshot", diagram: "Diagram", open: "Open full-size image", quizErr: "Quiz JSON error" },
} as const;

function makeComponents(lang: "vi" | "en"): Components {
  const k = KIND[lang];
  return {
  pre({ node, children, ...rest }) {
    const code = node?.children.find((c): c is Element => c.type === "element" && c.tagName === "code");
    const cls = (code?.properties?.className as string[] | undefined) ?? [];
    if (code && cls.includes("language-quiz")) {
      let questions: QuizQuestion[] = [];
      try {
        questions = JSON.parse(hastText(code));
      } catch (e) {
        return <pre className="text-red-400">{k.quizErr}: {String(e)}</pre>;
      }
      return <Quiz questions={questions} />;
    }
    const lang = cls.find((c) => c.startsWith("language-"))?.replace("language-", "");
    return (
      <div className="group relative">
        {lang && (
          <span className="pointer-events-none absolute top-2 right-3 z-10 font-mono text-[11px] tracking-wider text-slate-400 uppercase">
            {lang}
          </span>
        )}
        <pre {...rest}>{children}</pre>
      </div>
    );
  },
  p({ node, children }) {
    if (isImageOnly(node)) return <div className="figure-group">{children}</div>;
    return <p>{children}</p>;
  },
  img({ src, alt, title }) {
    const href = typeof src === "string" ? src : undefined;
    const isUi = href?.includes("/images/ui/");
    const kind = href?.includes("/images/results/") ? k.result : isUi ? k.ui : k.diagram;
    return (
      <figure className="lesson-figure">
        <a href={href} target="_blank" rel="noreferrer" title={k.open}>
          {/* eslint-disable-next-line @next/next/no-img-element */}
          <img src={href} alt={alt ?? ""} loading="lazy" className={isUi ? "shot" : undefined} />
        </a>
        {(title || alt) && (
          <figcaption>
            <span className="figure-kind">{kind}</span>
            {title || alt}
          </figcaption>
        )}
      </figure>
    );
  },
  h2({ children }) {
    const id = slugify(childText(children).replace(/[`*_$]/g, ""));
    return (
      <h2 id={id}>
        <a href={`#${id}`} className="!text-inherit !no-underline">
          {children}
        </a>
      </h2>
    );
  },
  table({ children }) {
    return (
      <div className="overflow-x-auto">
        <table>{children}</table>
      </div>
    );
  },
  a({ href, children }) {
    const external = href?.startsWith("http");
    return (
      <a href={href} {...(external ? { target: "_blank", rel: "noreferrer" } : {})}>
        {children}
      </a>
    );
  },
  };
}

const componentsByLang = { vi: makeComponents("vi"), en: makeComponents("en") };

export default function Markdown({ source, lang = "vi" }: { source: string; lang?: "vi" | "en" }) {
  return (
    <div className="lesson">
      <ReactMarkdown
        remarkPlugins={[remarkGfm]}
        rehypePlugins={[[rehypeHighlight, { plainText: ["quiz", "text", "txt"] }]]}
        components={componentsByLang[lang]}
      >
        {source}
      </ReactMarkdown>
    </div>
  );
}
